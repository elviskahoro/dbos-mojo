"""DBOS-style durable execution engine: workflows, steps, queues, recovery, messaging,
events, durable sleep, scheduling, and workflow management, over `Db`.

Model: a workflow is a registered function `def(mut Ctx, String) raises -> String`. Its
status row and every step result are persisted. After a crash `recover` re-runs PENDING
workflows from the top; steps with recorded results return them instead of re-executing.
Step functions should be idempotent where they touch the outside world (at-least-once,
as in DBOS).
"""
from std.collections import Dict
from std.memory import ArcPointer
from cron import Cron
from codec import Codec
from admin import cancel_workflow
from db import Db
from trace import TraceRecord
from json import encode_list, decode_list
from value import Value, P, now_ns, now_ms, sleep_ms

comptime PENDING = "PENDING"
comptime ENQUEUED = "ENQUEUED"
comptime SUCCESS = "SUCCESS"
comptime ERROR = "ERROR"
comptime CANCELLED = "CANCELLED"
comptime MAX_RECOVERY = "MAX_RECOVERY_ATTEMPTS_EXCEEDED"

comptime StepFn = def(String) raises thin -> String


def _is_terminal(status: String) -> Bool:
    return status == SUCCESS or status == ERROR or status == CANCELLED or status == MAX_RECOVERY


def insert_workflow(
    mut db: Db,
    executor: String,
    wf_id: String,
    name: String,
    input: String,
    status: String,
    queue: String = "",
    priority: Int = 0,
    dedup_id: String = "",
    timeout_ms: Int = 0,
    parent_id: String = "",
    app_version: String = "",
) raises -> Bool:
    """Create the status row; False if the id already exists (idempotent start)."""
    var now = now_ms()
    var deadline = (now + timeout_ms) if timeout_ms > 0 else 0
    var n = db.execute(
        "INSERT INTO workflow_status(id,name,status,input,queue,priority,dedup_id,"
        "created_at,updated_at,deadline,executor_id,started_at,parent_id,app_version)"
        " VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(id) DO NOTHING",
        P(
            wf_id, name, status, db.pack(input), queue, priority, dedup_id, now, now, deadline,
            executor, now if status == PENDING else 0, parent_id, app_version,
        ),
    )
    return n == 1


struct Ctx:
    """Per-execution context handed to a workflow function."""

    var db: Db
    var wf_id: String
    var next_step: Int
    var executor: String
    var app_version: String
    var span_key: String
    var parent_span_key: String
    var trace_key: String
    var op_start: Int
    var fns: ArcPointer[Dict[String, def(mut Self, String) raises thin -> String]]

    def __init__(
        out self,
        db: Db,
        wf_id: String,
        executor: String,
        app_version: String,
        fns: ArcPointer[Dict[String, def(mut Self, String) raises thin -> String]],
    ):
        self.db = db.copy()
        self.wf_id = wf_id
        self.next_step = 0
        self.executor = executor
        self.app_version = app_version
        self.span_key = String()
        self.parent_span_key = String()
        self.trace_key = wf_id
        self.op_start = 0
        self.fns = fns

    @staticmethod
    def execute(
        mut db: Db,
        executor: String,
        app_version: String,
        fns: ArcPointer[Dict[String, def(mut Self, String) raises thin -> String]],
        wf_id: String,
    ) raises -> String:
        """Run (or replay) workflow `wf_id` to completion and persist the outcome."""
        var rows = db.query(
            "SELECT name, COALESCE(input,'') FROM workflow_status WHERE id=?", P(wf_id)
        )
        var name = rows[0][0].text()
        var input = db.unpack(rows[0][1].text())
        if name not in fns[]:
            raise Error("workflow '" + name + "' is not registered")
        var f = fns[][name]
        var ctx = Ctx(db, wf_id, executor, app_version, fns)
        var t0 = now_ns()
        ctx._begin_trace()
        try:
            var out = f(ctx, input)
            try:
                ctx._end_trace(name, t0, String())
            except:
                pass  # tracing must never fail a workflow
            _ = db.execute(
                "UPDATE workflow_status SET status=?, output=?, updated_at=? WHERE id=? AND status=?",
                P(SUCCESS, db.pack(out), now_ms(), wf_id, PENDING),
            )
            return out
        except e:
            var msg = String(e)
            try:
                ctx._end_trace(name, t0, msg)
            except:
                pass
            _ = db.execute(
                "UPDATE workflow_status SET status=?, error=?, updated_at=? WHERE id=? AND status=?",
                P(ERROR, msg, now_ms(), wf_id, PENDING),
            )
            raise Error(msg)

    def _begin_trace(mut self) raises:
        """Work out this workflow's span key, its parent's, and the trace it belongs to."""
        if not self.db.trace[].enabled:
            return
        var rows = self.db.query(
            "SELECT COALESCE(recovery_attempts,0), COALESCE(parent_id,'') FROM workflow_status WHERE id=?",
            P(self.wf_id),
        )
        if len(rows) == 0:
            return
        self.span_key = self.wf_id + "#" + String(rows[0][0].int())
        var parent = rows[0][1].text()
        var root = self.wf_id
        var depth = 0
        var cur = parent
        while cur != "" and depth < 64:
            var pr = self.db.query(
                "SELECT COALESCE(parent_id,''), COALESCE(recovery_attempts,0) FROM workflow_status WHERE id=?",
                P(cur),
            )
            if len(pr) == 0:
                break
            if depth == 0:
                self.parent_span_key = cur + "#" + String(pr[0][1].int())
            root = cur
            cur = pr[0][0].text()
            depth += 1
        self.trace_key = root

    def _end_trace(mut self, name: String, start: Int, error: String) raises:
        var t = self.db.trace
        if not t[].enabled:
            return
        var rows = self.db.query(
            "SELECT COALESCE(queue,''), COALESCE(auth_user,''), COALESCE(assumed_role,''), COALESCE(auth_roles,'')"
            " FROM workflow_status WHERE id=?",
            P(self.wf_id),
        )
        var r = TraceRecord(name, self.span_key, self.parent_span_key, self.trace_key)
        r.start_ns = start
        r.end_ns = now_ns()
        r.add(t[].attr("operationUUID"), self.wf_id)
        r.add(t[].attr("operationType"), "workflow")
        if t[].app_id != "":
            r.add(t[].attr("applicationID"), t[].app_id)
        if self.app_version != "":
            r.add(t[].attr("applicationVersion"), self.app_version)
        r.add(t[].attr("executorID"), self.executor)
        if len(rows) > 0:
            if rows[0][0].text() != "":
                r.add(t[].attr("queueName"), rows[0][0].text())
            if rows[0][1].text() != "":
                r.add(t[].attr("authenticatedUser"), rows[0][1].text())
            if rows[0][3].text() != "":
                r.add(t[].attr("authenticatedUserRoles"), rows[0][3].text())
            if rows[0][2].text() != "":
                r.add(t[].attr("authenticatedUserAssumedRole"), rows[0][2].text())
        for i in range(len(t[].extra_keys)):
            r.add(t[].extra_keys[i], t[].extra_values[i])
        r.error = error
        t[].push(r^)

    @staticmethod
    def finish(
        mut db: Db,
        executor: String,
        app_version: String,
        fns: ArcPointer[Dict[String, def(mut Self, String) raises thin -> String]],
        wf_id: String,
    ) raises -> String:
        """Result of an already-started workflow, running it if still PENDING."""
        var rows = db.query(
            "SELECT status, COALESCE(output,''), COALESCE(error,'') FROM workflow_status WHERE id=?",
            P(wf_id),
        )
        var st = rows[0][0].text()
        if st == SUCCESS:
            return db.unpack(rows[0][1].text())
        if st == ERROR or st == CANCELLED or st == MAX_RECOVERY:
            raise Error(st + ": " + rows[0][2].text())
        if st == ENQUEUED:
            raise Error("workflow " + wf_id + " is enqueued; use dispatch()")
        return Ctx.execute(db, executor, app_version, fns, wf_id)

    def start_child(
        mut self, name: String, input: String = "", child_id: String = "", timeout_ms: Int = 0
    ) raises -> String:
        """Run a child workflow to completion and return its output. The child id is derived from this
        workflow and step number unless given, so a replay finds the same child; its result is
        checkpointed in this workflow and a child error re-raises here."""
        var n = self.next_step
        self.next_step += 1
        var rec = self._recorded(n)
        if rec:
            var r = rec.value()
            if r[2]:
                raise Error(r[1])
            return r[0]
        self._check_live()
        var id = child_id if child_id != "" else self.wf_id + "-c" + String(n)
        _ = insert_workflow(
            self.db, self.executor, id, name, input, PENDING, timeout_ms=timeout_ms, parent_id=self.wf_id,
            app_version=self.app_version,
        )
        _ = self.db.execute(
            "UPDATE workflow_status SET"
            " auth_user=(SELECT auth_user FROM workflow_status WHERE id=?),"
            " assumed_role=(SELECT assumed_role FROM workflow_status WHERE id=?),"
            " auth_roles=(SELECT auth_roles FROM workflow_status WHERE id=?)"
            " WHERE id=? AND auth_user IS NULL AND auth_roles IS NULL",
            P(self.wf_id, self.wf_id, self.wf_id, id),
        )
        try:
            var out = Ctx.finish(self.db, self.executor, self.app_version, self.fns, id)
            self._record(n, "DBOS.child:" + name, out, None)
            return out
        except e:
            var msg = String(e)
            self._record(n, "DBOS.child:" + name, "", msg)
            raise Error(msg)

    def enqueue_child(
        mut self, queue: String, name: String, input: String = "", child_id: String = "", priority: Int = 0
    ) raises -> String:
        """Enqueue a child on `queue` and return its id (checkpointed); fetch it with `get_result`."""
        var n = self.next_step
        self.next_step += 1
        var rec = self._recorded(n)
        if rec:
            return rec.value()[0]
        self._check_live()
        var id = child_id if child_id != "" else self.wf_id + "-c" + String(n)
        _ = insert_workflow(
            self.db, self.executor, id, name, input, ENQUEUED, queue, priority, parent_id=self.wf_id,
            app_version=self.app_version,
        )
        _ = self.db.execute(
            "UPDATE workflow_status SET"
            " auth_user=(SELECT auth_user FROM workflow_status WHERE id=?),"
            " assumed_role=(SELECT assumed_role FROM workflow_status WHERE id=?),"
            " auth_roles=(SELECT auth_roles FROM workflow_status WHERE id=?)"
            " WHERE id=? AND auth_user IS NULL AND auth_roles IS NULL",
            P(self.wf_id, self.wf_id, self.wf_id, id),
        )
        self._record(n, "DBOS.enqueueChild:" + name, id, None)
        return id

    def get_result(mut self, wf_id: String, timeout_ms: Int = 0) raises -> Optional[String]:
        """Wait (polling) for another workflow to finish; checkpointed, so replays do not wait again.
        None on timeout; raises if that workflow ended in ERROR/CANCELLED."""
        var n = self.next_step
        self.next_step += 1
        var rec = self._recorded(n)
        if rec:
            var r = rec.value()
            if r[2]:
                raise Error(r[1])
            return r[0]
        var deadline = now_ms() + timeout_ms
        while True:
            self._check_live()
            var rows = self.db.query(
                "SELECT status, COALESCE(output,''), COALESCE(error,'') FROM workflow_status WHERE id=?",
                P(wf_id),
            )
            if len(rows) > 0:
                var st = rows[0][0].text()
                if st == SUCCESS:
                    var out = self.db.unpack(rows[0][1].text())
                    self._record(n, "DBOS.getResult", out, None)
                    return out
                if _is_terminal(st):
                    var msg = st + ": " + rows[0][2].text()
                    self._record(n, "DBOS.getResult", "", msg)
                    raise Error(msg)
            if now_ms() >= deadline:
                return None
            sleep_ms(20)

    def _check_live(mut self) raises:
        var rows = self.db.query(
            "SELECT status, COALESCE(deadline,0) FROM workflow_status WHERE id=?",
            P(self.wf_id),
        )
        if len(rows) == 0:
            return
        var st = rows[0][0].text()
        if st == CANCELLED:
            raise Error("workflow " + self.wf_id + " was cancelled")
        var dl = rows[0][1].int()
        if dl > 0 and now_ms() > dl:
            _ = self.db.execute(
                "UPDATE workflow_status SET status=?, error=? WHERE id=? AND status=?",
                P(CANCELLED, "deadline exceeded", self.wf_id, PENDING),
            )
            raise Error("workflow " + self.wf_id + " exceeded its deadline")

    def _recorded(mut self, n: Int) raises -> Optional[Tuple[String, String, Bool]]:
        """(output, error, is_error) of step n if already recorded."""
        var rows = self.db.query(
            "SELECT COALESCE(output,''), COALESCE(error,''),"
            " CASE WHEN error IS NULL THEN 0 ELSE 1 END"
            " FROM step_output WHERE wf=? AND step=?",
            P(self.wf_id, n),
        )
        if len(rows) == 0:
            return None
        return (self.db.unpack(rows[0][0].text()), rows[0][1].text(), rows[0][2].int() == 1)

    def _span(mut self, name: String, n: Int, start: Int, error: String) raises:
        """Append a finished span for the checkpointed operation `name` (no-op unless tracing is on)."""
        var t = self.db.trace
        if not t[].enabled:
            return
        var end = now_ns()
        var r = TraceRecord(name, self.span_key + "/" + String(n), self.span_key, self.trace_key)
        r.start_ns = start if start > 0 else end
        r.end_ns = end
        var op = String("step")
        if name.startswith("DBOS."):
            op = String(name[byte=5:])
        r.add(t[].attr("operationUUID"), self.wf_id)
        r.add(t[].attr("operationType"), op)
        if t[].app_id != "":
            r.add(t[].attr("applicationID"), t[].app_id)
        if self.app_version != "":
            r.add(t[].attr("applicationVersion"), self.app_version)
        r.add(t[].attr("executorID"), self.executor)
        for i in range(len(t[].extra_keys)):
            r.add(t[].extra_keys[i], t[].extra_values[i])
        r.error = error
        t[].push(r^)

    def _record(
        mut self, n: Int, name: String, output: String, error: Optional[String]
    ) raises:
        self._span(name, n, self.op_start, error.value() if error else String())
        self.op_start = 0
        if error:
            _ = self.db.execute(
                "INSERT INTO step_output(wf,step,name,output,error) VALUES(?,?,?,NULL,?)"
                " ON CONFLICT(wf,step) DO NOTHING",
                P(self.wf_id, n, name, error.value()),
            )
        else:
            _ = self.db.execute(
                "INSERT INTO step_output(wf,step,name,output) VALUES(?,?,?,?)"
                " ON CONFLICT(wf,step) DO NOTHING",
                P(self.wf_id, n, name, self.db.pack(output)),
            )

    def step(
        mut self,
        name: String,
        f: StepFn,
        arg: String = "",
        max_attempts: Int = 1,
        backoff_ms: Int = 100,
    ) raises -> String:
        """Run `f(arg)` once; replays return the recorded result (or re-raise the recorded error)."""
        var n = self.next_step
        self.next_step += 1
        var rec = self._recorded(n)
        if rec:
            var r = rec.value()
            if r[2]:
                raise Error(r[1])
            return r[0]
        self._check_live()
        self.op_start = now_ns()
        var delay = backoff_ms
        var last = String()
        var ok = False
        var result = String()
        for attempt in range(max_attempts):
            try:
                result = f(arg)
                self._record(n, name, result, None)
                ok = True
                break
            except e:
                last = String(e)
                if attempt + 1 < max_attempts:
                    sleep_ms(delay)
                    delay *= 2
        if ok:
            self._check_live()  # a deadline that passed while the step ran stops the workflow now
            return result
        self._record(n, name, "", last)
        raise Error(last)

    def step_as[
        In: Codec, Out: Codec
    ](
        mut self,
        name: String,
        f: def(In.T) raises thin -> Out.T,
        arg: In.T,
        max_attempts: Int = 1,
        backoff_ms: Int = 100,
    ) raises -> Out.T:
        """Typed step: the argument and result go through `In`/`Out` codecs, so the compiler checks
        that `f` takes `In.T` and returns `Out.T`. Replays decode the recorded result."""
        var n = self.next_step
        self.next_step += 1
        var rec = self._recorded(n)
        if rec:
            var r = rec.value()
            if r[2]:
                raise Error(r[1])
            return Out.decode(r[0])
        self._check_live()
        self.op_start = now_ns()
        var delay = backoff_ms
        var last = String()
        for attempt in range(max_attempts):
            try:
                var enc = Out.encode(f(arg.copy()))
                self._record(n, name, enc, None)
                return Out.decode(enc)
            except e:
                last = String(e)
                if attempt + 1 < max_attempts:
                    sleep_ms(delay)
                    delay *= 2
        self._record(n, name, "", last)
        raise Error(last)

    def _ident(mut self, col: String) raises -> String:
        var rows = self.db.query("SELECT COALESCE(" + col + ",'') FROM workflow_status WHERE id=?", P(self.wf_id))
        return rows[0][0].text() if len(rows) > 0 else String()

    def authenticated_user(mut self) raises -> String:
        return self._ident("auth_user")

    def assumed_role(mut self) raises -> String:
        return self._ident("assumed_role")

    def authenticated_roles(mut self) raises -> List[String]:
        var s = self._ident("auth_roles")
        return decode_list(s) if s != "" else List[String]()

    def _step_name(mut self, n: Int) raises -> Optional[String]:
        var rows = self.db.query("SELECT COALESCE(name,'') FROM step_output WHERE wf=? AND step=?", P(self.wf_id, n))
        if len(rows) == 0:
            return None
        return rows[0][0].text()

    def patch(mut self, name: String) raises -> Bool:
        """Safe code change for in-flight workflows. True: run the new code (a new execution, or one that
        has not yet reached this point). False: this execution already ran the old code here, so keep it.
        Put the new code under `if ctx.patch("x"):` and the old code in the else branch."""
        var label = "DBOS.patch:" + name
        var have = self._step_name(self.next_step)
        if not have:
            self._check_live()
            self._record(self.next_step, label, "", None)
            self.next_step += 1
            return True
        if have.value() == label:
            self.next_step += 1
            return True
        return False

    def deprecate_patch(mut self, name: String) raises:
        """Call once every execution that predates `patch(name)` has finished: drops the else branch.
        Keeps the step numbering of executions that already recorded the marker."""
        var have = self._step_name(self.next_step)
        if have and have.value() == "DBOS.patch:" + name:
            self.next_step += 1

    def sleep(mut self, ms: Int) raises:
        """Durable sleep: the wake-up time is checkpointed, so restarts do not restart the clock."""
        var n = self.next_step
        self.next_step += 1
        var wake: Int
        var rec = self._recorded(n)
        if rec:
            wake = Int(rec.value()[0])
        else:
            wake = now_ms() + ms
            self._record(n, "DBOS.sleep", String(wake), None)
        sleep_ms(wake - now_ms())

    def send(mut self, dest: String, topic: String, message: String) raises:
        """Send a message to another workflow; exactly once per (workflow, step)."""
        var n = self.next_step
        self.next_step += 1
        if self._recorded(n):
            return
        self.db.begin()
        try:
            _ = self.db.execute(
                "INSERT INTO notifications VALUES(?,?,?,?,?)",
                P(now_ns(), dest, topic, message, now_ms()),
            )
            self._record(n, "DBOS.send", "", None)
            self.db.commit()
        except e:
            self.db.rollback()
            raise Error(String(e))

    def recv(mut self, topic: String, timeout_ms: Int = 0) raises -> Optional[String]:
        """Take this workflow's oldest message on `topic`; None on timeout. Checkpointed."""
        var n = self.next_step
        self.next_step += 1
        var rec = self._recorded(n)
        if rec:
            var o = rec.value()[0]
            if o.startswith("1"):
                return String(o[byte=1:])
            return None
        var deadline = now_ms() + timeout_ms
        while True:
            self._check_live()
            self.db.begin()
            try:
                var rows = self.db.query(
                    "SELECT seq, message FROM notifications WHERE dest=? AND topic=?"
                    " ORDER BY seq LIMIT 1",
                    P(self.wf_id, topic),
                )
                if len(rows) > 0:
                    var msg = rows[0][1].text()
                    var got = self.db.execute(
                        "DELETE FROM notifications WHERE seq=?", P(rows[0][0])
                    )
                    if got == 1:
                        self._record(n, "DBOS.recv", "1" + msg, None)
                        self.db.commit()
                        return msg
                self.db.rollback()
            except e:
                self.db.rollback()
                raise Error(String(e))
            if now_ms() >= deadline:
                self._record(n, "DBOS.recv", "0", None)
                return None
            sleep_ms(20)

    def _stream_append(mut self, key: String, value: String, closed: Bool, label: String) raises:
        var n = self.next_step
        self.next_step += 1
        if self._recorded(n):
            return
        self._check_live()
        self.db.begin()
        try:
            var rows = self.db.query(
                "SELECT COALESCE(MAX(seq)+1,0), COALESCE(MAX(closed),0) FROM workflow_streams WHERE wf=? AND key=?",
                P(self.wf_id, key),
            )
            if rows[0][1].int() == 1:
                raise Error("stream '" + key + "' is closed")
            _ = self.db.execute(
                "INSERT INTO workflow_streams(wf,key,seq,value,closed) VALUES(?,?,?,?,?)",
                P(self.wf_id, key, rows[0][0].int(), value, 1 if closed else 0),
            )
            self._record(n, label, "", None)
            self.db.commit()
        except e:
            self.db.rollback()
            raise Error(String(e))

    def write_stream(mut self, key: String, value: String) raises:
        """Append a value to this workflow's stream `key` (exactly once across replays)."""
        self._stream_append(key, value, False, "DBOS.writeStream")

    def close_stream(mut self, key: String) raises:
        """End the stream; readers see `closed`. Writing after close raises."""
        self._stream_append(key, "", True, "DBOS.closeStream")

    def set_event(mut self, key: String, value: String) raises:
        var n = self.next_step
        self.next_step += 1
        if self._recorded(n):
            return
        self.db.begin()
        try:
            _ = self.db.execute(
                "INSERT INTO workflow_events VALUES(?,?,?) ON CONFLICT(wf,key)"
                " DO UPDATE SET value=excluded.value",
                P(self.wf_id, key, value),
            )
            self._record(n, "DBOS.setEvent", "", None)
            self.db.commit()
        except e:
            self.db.rollback()
            raise Error(String(e))


def get_event(db: Db, wf_id: String, key: String, timeout_ms: Int = 0) raises -> Optional[String]:
    """Read an event another workflow published; waits up to timeout_ms."""
    var d = db.copy()
    var deadline = now_ms() + timeout_ms
    while True:
        var rows = d.query(
            "SELECT value FROM workflow_events WHERE wf=? AND key=?", P(wf_id, key)
        )
        if len(rows) > 0:
            return rows[0][0].text()
        if now_ms() >= deadline:
            return None
        sleep_ms(20)


struct StreamRead(Movable):
    var values: List[String]
    var next_offset: Int
    var closed: Bool

    def __init__(out self):
        self.values = List[String]()
        self.next_offset = 0
        self.closed = False


def read_stream(db: Db, wf_id: String, key: String, offset: Int = 0, timeout_ms: Int = 0) raises -> StreamRead:
    """Values written to a workflow's stream at positions >= offset. Waits up to timeout_ms for the
    first new value (or the close marker). Pass `next_offset` back in to continue; stop when `closed`."""
    var d = db.copy()
    var deadline = now_ms() + timeout_ms
    while True:
        var out = StreamRead()
        out.next_offset = offset
        var rows = d.query(
            "SELECT seq, value, closed FROM workflow_streams WHERE wf=? AND key=? AND seq>=? ORDER BY seq",
            P(wf_id, key, offset),
        )
        for r in rows:
            out.next_offset = r[0].int() + 1
            if r[2].int() == 1:
                out.closed = True
            else:
                out.values.append(r[1].text())
        if len(rows) > 0 or now_ms() >= deadline:
            return out^
        sleep_ms(20)


def send(db: Db, dest: String, topic: String, message: String) raises:
    """Send from outside a workflow (not deduplicated)."""
    var d = db.copy()
    _ = d.execute(
        "INSERT INTO notifications VALUES(?,?,?,?,?)",
        P(now_ns(), dest, topic, message, now_ms()),
    )


comptime WorkflowFn = def(mut Ctx, String) raises thin -> String


struct Engine:
    """Workflow registry bound to a database and an executor identity."""

    var db: Db
    var executor: String
    var app_version: String
    var fns: ArcPointer[Dict[String, WorkflowFn]]
    var required_roles: Dict[String, List[String]]

    def __init__(out self, db: Db, executor: String = "local", app_version: String = ""):
        """`app_version` tags the workflows this engine starts; queued and recovered workflows run only
        on engines with the same version (an empty version on either side matches anything)."""
        self.db = db.copy()
        self.executor = executor
        self.app_version = app_version
        self.fns = ArcPointer[Dict[String, WorkflowFn]](Dict[String, WorkflowFn]())
        self.required_roles = Dict[String, List[String]]()

    def register(mut self, name: String, f: WorkflowFn, required_roles: List[String] = List[String]()):
        """Register a workflow. With `required_roles`, `start`/`enqueue` need a caller holding one of them."""
        self.fns[][name] = f
        if len(required_roles) > 0:
            self.required_roles[name] = required_roles.copy()

    def _authorize(self, name: String, roles: List[String]) raises -> String:
        """The role the workflow runs as: the first caller role that satisfies `required_roles`."""
        if name not in self.required_roles:
            return String()
        for need in self.required_roles[name]:
            for have in roles:
                if need == have:
                    return need
        raise Error("not authorized to run workflow '" + name + "'")

    def _identify(mut self, wf_id: String, user: String, role: String, roles: List[String]) raises:
        _ = self.db.execute(
            "UPDATE workflow_status SET auth_user=?, assumed_role=?, auth_roles=? WHERE id=?",
            P(user, role, encode_list(roles), wf_id),
        )

    # ---- status ----
    def status(mut self, wf_id: String) raises -> Optional[String]:
        var rows = self.db.query(
            "SELECT status FROM workflow_status WHERE id=?", P(wf_id)
        )
        if len(rows) == 0:
            return None
        return rows[0][0].text()

    def output(mut self, wf_id: String) raises -> Optional[String]:
        var rows = self.db.query(
            "SELECT output FROM workflow_status WHERE id=? AND status=?",
            P(wf_id, SUCCESS),
        )
        if len(rows) == 0:
            return None
        return self.db.unpack(rows[0][0].text())

    def list_workflows(
        mut self, status: String = "", queue: String = "", name: String = ""
    ) raises -> List[String]:
        var sql = String("SELECT id FROM workflow_status WHERE 1=1")
        var args = List[Value]()
        if status != "":
            sql += " AND status=?"
            args.append(Value(status))
        if queue != "":
            sql += " AND queue=?"
            args.append(Value(queue))
        if name != "":
            sql += " AND name=?"
            args.append(Value(name))
        sql += " ORDER BY created_at, id"
        var rows = self.db.query(sql, args)
        var out = List[String]()
        for r in rows:
            out.append(r[0].text())
        return out^

    # ---- starting ----
    def _insert(
        mut self,
        wf_id: String,
        name: String,
        input: String,
        status: String,
        queue: String = "",
        priority: Int = 0,
        dedup_id: String = "",
        timeout_ms: Int = 0,
    ) raises -> Bool:
        return insert_workflow(
            self.db, self.executor, wf_id, name, input, status, queue, priority, dedup_id, timeout_ms,
            app_version=self.app_version,
        )

    def _execute(mut self, wf_id: String) raises -> String:
        return Ctx.execute(self.db, self.executor, self.app_version, self.fns, wf_id)

    def _finish(mut self, wf_id: String) raises -> String:
        return Ctx.finish(self.db, self.executor, self.app_version, self.fns, wf_id)

    def start(
        mut self,
        name: String,
        wf_id: String,
        input: String = "",
        timeout_ms: Int = 0,
        user: String = "",
        roles: List[String] = List[String](),
    ) raises -> String:
        """Run a workflow synchronously. Starting an existing id returns its recorded result.
        `user`/`roles` identify the caller and are checked against the workflow's required roles."""
        var role = self._authorize(name, roles)
        if self._insert(wf_id, name, input, PENDING, timeout_ms=timeout_ms) and (user != "" or len(roles) > 0):
            self._identify(wf_id, user, role, roles)
        return self._finish(wf_id)

    # ---- queues ----
    def enqueue(
        mut self,
        queue: String,
        name: String,
        wf_id: String,
        input: String = "",
        priority: Int = 0,
        dedup_id: String = "",
        user: String = "",
        roles: List[String] = List[String](),
        partition_key: String = "",
        delay_ms: Int = 0,
    ) raises:
        """Add a workflow to `queue`. A dedup_id may be held by only one active workflow per queue.
        `partition_key` places it in a per-key sub-queue (see `dispatch_partitions`); `delay_ms` keeps it
        from being claimed until that long from now."""
        if dedup_id != "":
            var rows = self.db.query(
                "SELECT id FROM workflow_status WHERE queue=? AND dedup_id=?"
                " AND status IN ('ENQUEUED','PENDING')",
                P(queue, dedup_id),
            )
            if len(rows) > 0:
                raise Error("deduplication id '" + dedup_id + "' is already active in queue " + queue)
        var role = self._authorize(name, roles)
        if self._insert(wf_id, name, input, ENQUEUED, queue, priority, dedup_id):
            if user != "" or len(roles) > 0:
                self._identify(wf_id, user, role, roles)
            if partition_key != "" or delay_ms > 0:
                _ = self.db.execute(
                    "UPDATE workflow_status SET queue_partition_key=?, delay_until=? WHERE id=?",
                    P(partition_key, now_ms() + delay_ms if delay_ms > 0 else 0, wf_id),
                )

    def dispatch(
        mut self,
        queue: String,
        worker_concurrency: Int = 0,
        global_concurrency: Int = 0,
        rate_limit: Int = 0,
        rate_period_ms: Int = 60000,
        partition_key: String = "",
        max_tasks: Int = 100,
    ) raises -> Int:
        """Claim and run eligible enqueued workflows (lowest priority number, then oldest first).

        Limits (0 = unlimited): worker_concurrency counts this executor's PENDING workflows,
        global_concurrency all PENDING in the queue, rate_limit starts per rate_period_ms. With a
        `partition_key` only that partition is considered and the limits apply within it. Delayed
        workflows are skipped until due. Claims use a conditional UPDATE, so concurrent dispatchers
        never double-run an id. At most `max_tasks` (0 = no cap) are claimed per call, so several
        dispatchers share a backlog instead of the fastest one taking it all. Returns the number of
        workflows run (failed ones count).
        """
        var pk = String()
        var pka = List[Value]()
        if partition_key != "":
            pk = " AND COALESCE(queue_partition_key,'')=?"
            pka.append(Value(partition_key))
        var cap = max_tasks if max_tasks > 0 else 1000000
        var pending_all = self.db.query(
            "SELECT COUNT(*) FROM workflow_status WHERE queue=? AND status=?" + pk,
            P(queue, PENDING) + pka.copy())[0][0].int()
        var pending_me = self.db.query(
            "SELECT COUNT(*) FROM workflow_status WHERE queue=? AND status=? AND executor_id=?" + pk,
            P(queue, PENDING, self.executor) + pka.copy())[0][0].int()
        if worker_concurrency > 0:
            cap = min(cap, worker_concurrency - pending_me)
        if global_concurrency > 0:
            cap = min(cap, global_concurrency - pending_all)
        if rate_limit > 0:
            var started = self.db.query(
                "SELECT COUNT(*) FROM workflow_status WHERE queue=? AND started_at>?" + pk,
                P(queue, now_ms() - rate_period_ms) + pka.copy())[0][0].int()
            cap = min(cap, rate_limit - started)
        if cap <= 0:
            return 0
        var rows = self.db.query(
            "SELECT id FROM workflow_status WHERE queue=? AND status=?" + pk
            + " AND (COALESCE(app_version,'')=? OR COALESCE(app_version,'')='' OR ?='')"
            " AND COALESCE(delay_until,0)<=?"
            " ORDER BY priority, created_at, id LIMIT ?",
            P(queue, ENQUEUED) + pka.copy() + P(self.app_version, self.app_version, now_ms(), cap),
        )
        var claimed = List[String]()
        for r in rows:
            var id = r[0].text()
            var n = self.db.execute(
                "UPDATE workflow_status SET status=?, executor_id=?, started_at=?"
                " WHERE id=? AND status=?",
                P(PENDING, self.executor, now_ms(), id, ENQUEUED),
            )
            if n == 1:
                claimed.append(id)
        for id in claimed:
            try:
                _ = self._execute(id)
            except:
                pass  # outcome (ERROR) is persisted by _execute
        return len(claimed)

    def dispatch_partitions(
        mut self,
        queue: String,
        partition_concurrency: Int = 0,
        partition_worker_concurrency: Int = 0,
        partition_rate_limit: Int = 0,
        rate_period_ms: Int = 60000,
    ) raises -> Int:
        """Dispatch every partition that has enqueued work, each under its own limits: one busy key
        cannot starve the others."""
        var keys = self.db.query(
            "SELECT DISTINCT COALESCE(queue_partition_key,'') FROM workflow_status WHERE queue=? AND status=?",
            P(queue, ENQUEUED),
        )
        var total = 0
        for k in keys:
            total += self.dispatch(
                queue, partition_worker_concurrency, partition_concurrency, partition_rate_limit,
                rate_period_ms, k[0].text(),
            )
        return total

    # ---- recovery & management ----
    def recover(mut self, max_attempts: Int = 100) raises -> Int:
        """Resume this executor's PENDING workflows after a crash. Queued ones return to their
        queue; others re-run now. Returns how many were recovered."""
        var rows = self.db.query(
            "SELECT id, COALESCE(queue,''), recovery_attempts FROM workflow_status"
            " WHERE status=? AND executor_id=?"
            " AND (COALESCE(app_version,'')=? OR COALESCE(app_version,'')='' OR ?='')"
            " ORDER BY created_at, id",
            P(PENDING, self.executor, self.app_version, self.app_version),
        )
        var todo = List[String]()
        var queued = List[Bool]()
        for r in rows:
            var attempts = r[2].int() + 1
            var id = r[0].text()
            if attempts > max_attempts:
                _ = self.db.execute(
                    "UPDATE workflow_status SET status=? WHERE id=?", P(MAX_RECOVERY, id)
                )
                continue
            _ = self.db.execute(
                "UPDATE workflow_status SET recovery_attempts=? WHERE id=?",
                P(attempts, id),
            )
            todo.append(id)
            queued.append(r[1].text() != "")
        for i in range(len(todo)):
            if queued[i]:
                _ = self.db.execute(
                    "UPDATE workflow_status SET status=? WHERE id=?", P(ENQUEUED, todo[i])
                )
            else:
                try:
                    _ = self._execute(todo[i])
                except:
                    pass
        return len(todo)

    def cancel(mut self, wf_id: String) raises -> Bool:
        """Cancel a workflow that has not finished (and its children); it stops at its next step."""
        return cancel_workflow(self.db, wf_id)

    def resume(mut self, wf_id: String) raises -> String:
        """Restart a cancelled / recovery-exceeded workflow from its last completed step."""
        var n = self.db.execute(
            "UPDATE workflow_status SET status=?, error=NULL, recovery_attempts=0, deadline=0,"
            " executor_id=? WHERE id=? AND status IN (?,?)",
            P(PENDING, self.executor, wf_id, CANCELLED, MAX_RECOVERY),
        )
        if n != 1:
            raise Error("workflow " + wf_id + " is not resumable")
        return self._execute(wf_id)

    def fork(mut self, wf_id: String, new_id: String, start_step: Int) raises -> String:
        """Run a copy of `wf_id` under `new_id` that reuses steps before `start_step`."""
        var rows = self.db.query(
            "SELECT name, COALESCE(input,'') FROM workflow_status WHERE id=?", P(wf_id)
        )
        if len(rows) == 0:
            raise Error("unknown workflow " + wf_id)
        self.db.begin()
        try:
            _ = self._insert(new_id, rows[0][0].text(), rows[0][1].text(), PENDING)
            _ = self.db.execute(
                "INSERT INTO step_output(wf,step,name,output,error)"
                " SELECT ?,step,name,output,error FROM step_output WHERE wf=? AND step<?",
                P(new_id, wf_id, start_step),
            )
            self.db.commit()
        except e:
            self.db.rollback()
            raise Error(String(e))
        return self._execute(new_id)

    # ---- debouncing ----
    def debounce(
        mut self, name: String, key: String, delay_ms: Int, input: String = "", max_delay_ms: Int = 0
    ) raises -> String:
        """Delay a workflow until `key` has been quiet for `delay_ms`. Each call within the window pushes
        the start back and replaces the input; `max_delay_ms` (0 = none) caps the total wait since the
        first call. Returns the id the workflow will run under. Fire due ones with `run_debounced`."""
        var now = now_ms()
        self.db.begin()
        try:
            var rows = self.db.query(
                "SELECT wf_id, first_at FROM debounces WHERE wf_name=? AND key=?", P(name, key)
            )
            var id: String
            var first: Int
            if len(rows) > 0:
                id = rows[0][0].text()
                first = rows[0][1].int()
            else:
                id = "debounce-" + name + "-" + key + "-" + String(now_ns())
                first = now
            var fire = now + delay_ms
            if max_delay_ms > 0:
                fire = min(fire, first + max_delay_ms)
            _ = self.db.execute(
                "INSERT INTO debounces(wf_name,key,wf_id,input,first_at,fire_at) VALUES(?,?,?,?,?,?)"
                " ON CONFLICT(wf_name,key) DO UPDATE SET input=excluded.input, fire_at=excluded.fire_at",
                P(name, key, id, input, first, fire),
            )
            self.db.commit()
            return id
        except e:
            self.db.rollback()
            raise Error(String(e))

    def run_debounced(mut self, now: Int = -1) raises -> Int:
        """Start every debounced workflow whose quiet period has elapsed; returns how many. The claim is
        a conditional DELETE, so several schedulers never start one twice."""
        var t = now if now >= 0 else now_ms()
        var rows = self.db.query(
            "SELECT wf_name, key, wf_id, COALESCE(input,'') FROM debounces WHERE fire_at<=? ORDER BY fire_at",
            P(t),
        )
        var fired = 0
        for r in rows:
            var n = self.db.execute(
                "DELETE FROM debounces WHERE wf_name=? AND key=? AND wf_id=? AND fire_at<=?",
                P(r[0].text(), r[1].text(), r[2].text(), t),
            )
            if n != 1:
                continue
            _ = self._insert(r[2].text(), r[0].text(), r[3].text(), PENDING)
            fired += 1
            try:
                _ = self._finish(r[2].text())
            except:
                pass
        return fired

    # ---- scheduling ----
    def run_schedule(
        mut self, sched: String, name: String, cron: String, after_s: Int, upto_s: Int
    ) raises -> Int:
        """Start `name` once for each cron tick in (after_s, upto_s]. The workflow id is derived
        from the tick, so re-running the same window (or two schedulers) fires each tick once.
        Returns the number of ticks newly executed."""
        var ticks = Cron(cron).ticks_between(after_s, upto_s)
        var fired = 0
        for t in ticks:
            var id = "sched-" + sched + "-" + String(t)
            if self._insert(id, name, String(t), PENDING):
                fired += 1
                try:
                    _ = self._finish(id)
                except:
                    pass
        return fired
