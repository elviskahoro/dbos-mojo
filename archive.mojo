"""Workflow archive: copy finished workflows out of the system database, and let retention delete only
the ones already copied.

`WorkflowArchive` is the destination (`FileArchive` writes one JSON document per workflow; implement the
trait for object stores or Parquet). `archive_completed` snapshots each finished, not-yet-archived workflow
(status row, steps, events, streams) and logs it in `workflow_archive_log` keyed by the archive's id and the
workflow's completion time. `garbage_collect_archived` then deletes a workflow only if the log shows this
archive holds a snapshot of its current state, so a workflow that changed after archiving (for example
resumed and finished again) is archived again before it can be deleted.
"""
from std.os import makedirs
from std.os.path import exists
from admin import delete_workflows, steps_json, workflow_json, events_json
from db import Db
from json import quote
from value import P, now_ms


trait WorkflowArchive:
    def archive_id(self) -> String: ...
    def write(self, wf_id: String, document: String) raises: ...
    def read(self, wf_id: String) raises -> Optional[String]: ...


struct FileArchive(Copyable, WorkflowArchive):
    """One `<dir>/<workflow id>.json` per workflow. The id names the location and must not change once
    workflows are archived there."""

    var dir: String
    var id: String

    def __init__(out self, dir: String) raises:
        self.dir = dir
        self.id = "file:" + dir
        makedirs(dir, exist_ok=True)

    def archive_id(self) -> String:
        return self.id

    def _path(self, wf_id: String) -> String:
        var safe = String()
        for c in wf_id.codepoint_slices():
            if c == "/" or c == "\\":
                safe += "_"
            else:
                safe += c
        return self.dir + "/" + safe + ".json"

    def write(self, wf_id: String, document: String) raises:
        var tmp = self._path(wf_id) + ".tmp"
        with open(tmp, "w") as f:
            f.write(document)
        _ = _rename(tmp, self._path(wf_id))

    def read(self, wf_id: String) raises -> Optional[String]:
        var p = self._path(wf_id)
        if not exists(p):
            return None
        with open(p, "r") as f:
            return f.read()


def _rename(src: String, dst: String) raises -> Int:
    from blobs import rename

    return rename(src, dst)


def _snapshot(db: Db, wf_id: String) raises -> String:
    var wf = workflow_json(db, wf_id)
    return (
        '{"workflow":' + (wf.value() if wf else String("null"))
        + ',"steps":' + steps_json(db, wf_id)
        + ',"events":' + events_json(db, wf_id) + "}"
    )


def archive_completed[A: WorkflowArchive](mut db: Db, archive: A, limit: Int = 1000) raises -> Int:
    """Archive finished workflows whose current completion is not yet archived. Returns how many."""
    var rows = db.query(
        "SELECT w.id, COALESCE(w.updated_at,0) FROM workflow_status w"
        " WHERE w.status NOT IN ('PENDING','ENQUEUED') AND NOT EXISTS ("
        "SELECT 1 FROM workflow_archive_log a WHERE a.wf_id=w.id AND a.archive_id=? AND a.completed_at=COALESCE(w.updated_at,0))"
        " ORDER BY w.updated_at LIMIT ?",
        P(archive.archive_id(), limit),
    )
    var n = 0
    for r in rows:
        var id = r[0].text()
        archive.write(id, _snapshot(db, id))
        _ = db.execute(
            "DELETE FROM workflow_archive_log WHERE wf_id=? AND archive_id=?", P(id, archive.archive_id())
        )
        _ = db.execute(
            "INSERT INTO workflow_archive_log(wf_id,archive_id,completed_at,archived_at) VALUES(?,?,?,?)",
            P(id, archive.archive_id(), r[1].int(), now_ms()),
        )
        n += 1
    return n


def garbage_collect_archived[A: WorkflowArchive](
    mut db: Db, archive: A, older_than_ms: Int = 0, keep_latest: Int = 0
) raises -> Int:
    """Retention that only deletes workflows this archive holds a current snapshot of."""
    var ids = List[String]()
    var base = (
        "SELECT w.id FROM workflow_status w JOIN workflow_archive_log a ON a.wf_id=w.id AND a.archive_id=?"
        " AND a.completed_at=COALESCE(w.updated_at,0) WHERE w.status NOT IN ('PENDING','ENQUEUED')"
    )
    if older_than_ms > 0:
        for r in db.query(base + " AND w.updated_at<?", P(archive.archive_id(), older_than_ms)):
            ids.append(r[0].text())
    if keep_latest > 0:
        for r in db.query(
            base + " ORDER BY w.created_at DESC, w.id LIMIT 1000000 OFFSET ?", P(archive.archive_id(), keep_latest)
        ):
            ids.append(r[0].text())
    var n = delete_workflows(db, ids)
    for id in ids:
        _ = db.execute("DELETE FROM workflow_archive_log WHERE wf_id=? AND archive_id=?", P(id, archive.archive_id()))
    return n


def read_archived[A: WorkflowArchive](archive: A, wf_id: String) raises -> Optional[String]:
    """The archived snapshot (JSON) of a workflow, or None."""
    return archive.read(wf_id)
