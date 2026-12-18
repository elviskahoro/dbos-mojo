"""Workflow management shared by the CLI and the HTTP admin server: JSON views and
cancel/resume that need no workflow registry (so they work from any process)."""
from db import Db
from json import quote
from value import P, Value, now_ms

comptime _COLS = (
    "id, COALESCE(name,''), COALESCE(status,''), COALESCE(queue,''), COALESCE(created_at,0),"
    " COALESCE(updated_at,0), COALESCE(app_version,''), COALESCE(executor_id,''),"
    " COALESCE(parent_id,''), COALESCE(auth_user,''), COALESCE(assumed_role,'')"
)


def _row_json(r: List[Value], detail: Bool, db: Db) raises -> String:
    var s = (
        '{"workflow_id":' + quote(r[0].text())
        + ',"name":' + quote(r[1].text())
        + ',"status":' + quote(r[2].text())
        + ',"queue":' + quote(r[3].text())
        + ',"created_at":' + String(r[4].int())
        + ',"updated_at":' + String(r[5].int())
        + ',"app_version":' + quote(r[6].text())
        + ',"executor_id":' + quote(r[7].text())
        + ',"parent_id":' + quote(r[8].text())
        + ',"authenticated_user":' + quote(r[9].text())
        + ',"assumed_role":' + quote(r[10].text())
    )
    if detail:
        var d = db.query(
            "SELECT COALESCE(input,''), COALESCE(output,''), COALESCE(error,'') FROM workflow_status WHERE id=?",
            P(r[0].text()),
        )
        s += (
            ',"input":' + quote(db.unpack(d[0][0].text()))
            + ',"output":' + quote(db.unpack(d[0][1].text()))
            + ',"error":' + quote(d[0][2].text())
        )
    return s + "}"


def workflows_json(
    db: Db,
    status: String = "",
    queue: String = "",
    name: String = "",
    limit: Int = 100,
    executor: String = "",
    app_version: String = "",
    parent_id: String = "",
    start_ms: Int = 0,
    end_ms: Int = 0,
    offset: Int = 0,
) raises -> String:
    """JSON array of workflow summaries, newest first. Filters are ANDed; `start_ms`/`end_ms` bound
    created_at (epoch ms); `limit`/`offset` page through the result."""
    var sql = "SELECT " + _COLS + " FROM workflow_status WHERE 1=1"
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
    if executor != "":
        sql += " AND executor_id=?"
        args.append(Value(executor))
    if app_version != "":
        sql += " AND app_version=?"
        args.append(Value(app_version))
    if parent_id != "":
        sql += " AND parent_id=?"
        args.append(Value(parent_id))
    if start_ms > 0:
        sql += " AND created_at>=?"
        args.append(Value(start_ms))
    if end_ms > 0:
        sql += " AND created_at<=?"
        args.append(Value(end_ms))
    sql += " ORDER BY created_at DESC, id LIMIT ? OFFSET ?"
    args.append(Value(limit))
    args.append(Value(offset))
    var rows = db.query(sql, args)
    var out = String("[")
    for i in range(len(rows)):
        if i > 0:
            out += ","
        out += _row_json(rows[i], False, db)
    return out + "]"


def workflow_json(db: Db, wf_id: String) raises -> Optional[String]:
    """JSON object for one workflow including input/output/error; None if unknown."""
    var rows = db.query("SELECT " + _COLS + " FROM workflow_status WHERE id=?", P(wf_id))
    if len(rows) == 0:
        return None
    return _row_json(rows[0], True, db)


def steps_json(db: Db, wf_id: String) raises -> String:
    var rows = db.query(
        "SELECT step, COALESCE(name,''), COALESCE(output,''), COALESCE(error,'') FROM step_output"
        " WHERE wf=? ORDER BY step",
        P(wf_id),
    )
    var out = String("[")
    for i in range(len(rows)):
        if i > 0:
            out += ","
        var r = rows[i].copy()
        out += (
            '{"function_id":' + String(r[0].int()) + ',"function_name":' + quote(r[1].text())
            + ',"output":' + quote(db.unpack(r[2].text())) + ',"error":' + quote(r[3].text()) + "}"
        )
    return out + "]"


def cancel_workflow(mut db: Db, wf_id: String) raises -> Bool:
    """Cancel an unfinished workflow and its children; it stops at its next step."""
    var n = db.execute(
        "UPDATE workflow_status SET status='CANCELLED', updated_at=? WHERE id=? AND status IN ('PENDING','ENQUEUED')",
        P(now_ms(), wf_id),
    )
    var kids = db.query("SELECT id FROM workflow_status WHERE parent_id=?", P(wf_id))
    for k in kids:
        _ = cancel_workflow(db, k[0].text())
    return n == 1


def requeue_workflow(mut db: Db, wf_id: String, executor: String = "local") raises -> Bool:
    """Make a cancelled / recovery-exceeded workflow runnable again from its last completed step: queued
    ones go back to ENQUEUED, others become PENDING for `executor` (picked up by its `recover()`)."""
    var rows = db.query("SELECT COALESCE(queue,'') FROM workflow_status WHERE id=?", P(wf_id))
    if len(rows) == 0:
        return False
    var queued = rows[0][0].text() != ""
    var n = db.execute(
        "UPDATE workflow_status SET status=?, error=NULL, recovery_attempts=0, deadline=0, executor_id=?"
        " WHERE id=? AND status IN ('CANCELLED','MAX_RECOVERY_ATTEMPTS_EXCEEDED')",
        P("ENQUEUED" if queued else "PENDING", executor, wf_id),
    )
    return n == 1


def delete_workflows(mut db: Db, ids: List[String], delete_children: Bool = False) raises -> Int:
    """Delete finished workflows with their steps, events, streams and messages. Active (PENDING/ENQUEUED)
    ones are left alone. Returns how many were deleted."""
    var all = List[String]()
    for id in ids:
        all.append(id)
        if delete_children:
            var kids = db.query("SELECT id FROM workflow_status WHERE parent_id=?", P(id))
            for k in kids:
                all.append(k[0].text())
    var n = 0
    db.begin()
    try:
        for id in all:
            var done = db.query(
                "SELECT 1 FROM workflow_status WHERE id=? AND status NOT IN ('PENDING','ENQUEUED')", P(id)
            )
            if len(done) == 0:
                continue
            _ = db.execute("DELETE FROM step_output WHERE wf=?", P(id))
            _ = db.execute("DELETE FROM workflow_events WHERE wf=?", P(id))
            _ = db.execute("DELETE FROM workflow_streams WHERE wf=?", P(id))
            _ = db.execute("DELETE FROM notifications WHERE dest=?", P(id))
            n += db.execute("DELETE FROM workflow_status WHERE id=?", P(id))
        db.commit()
    except e:
        db.rollback()
        raise Error(String(e))
    return n


def garbage_collect(mut db: Db, older_than_ms: Int = 0, keep_latest: Int = 0) raises -> Int:
    """Retention: delete finished workflows last updated before `older_than_ms` (epoch ms) and/or beyond
    the newest `keep_latest`. Active workflows are never deleted."""
    var ids = List[String]()
    if older_than_ms > 0:
        var rows = db.query(
            "SELECT id FROM workflow_status WHERE status NOT IN ('PENDING','ENQUEUED') AND updated_at<?",
            P(older_than_ms),
        )
        for r in rows:
            ids.append(r[0].text())
    if keep_latest > 0:
        var rows = db.query(
            "SELECT id FROM workflow_status WHERE status NOT IN ('PENDING','ENQUEUED')"
            " ORDER BY created_at DESC, id LIMIT 1000000 OFFSET ?",
            P(keep_latest),
        )
        for r in rows:
            ids.append(r[0].text())
    return delete_workflows(db, ids)


def events_json(db: Db, wf_id: String) raises -> String:
    """All events a workflow has published, as a JSON object."""
    var rows = db.query("SELECT key, value FROM workflow_events WHERE wf=? ORDER BY key", P(wf_id))
    var out = String("{")
    for i in range(len(rows)):
        if i > 0:
            out += ","
        out += quote(rows[i][0].text()) + ":" + quote(rows[i][1].text())
    return out + "}"
