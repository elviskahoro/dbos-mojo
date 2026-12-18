"""Minimal HTTP admin server over POSIX sockets (FFI), no Python. Single-threaded, HTTP/1.0, JSON.

    GET  /dbos-healthz
    GET  /workflows[?status=&queue=&name=&executor=&app_version=&parent_id=&start_ms=&end_ms=&limit=&offset=]
    GET  /workflows/<id>
    GET  /workflows/<id>/steps
    GET  /workflows/<id>/events
    POST /workflows/<id>/cancel
    POST /workflows/<id>/resume[?executor=]

`serve(db, port)` blocks; `max_requests > 0` stops after that many (used by tests). Binds 127.0.0.1.
"""
from std.ffi import external_call
from admin import events_json, workflows_json, workflow_json, steps_json, cancel_workflow, requeue_workflow
from db import Db
from json import quote


def _bytes(s: String) -> List[UInt8]:
    var b = List[UInt8]()
    for x in s.as_bytes():
        b.append(x)
    return b^


def _query_param(query: String, name: String, default: String) -> String:
    for part in query.split("&"):
        var kv = String(part)
        if kv.startswith(name + "="):
            return String(kv[byte = name.byte_length() + 1 :])
    return default


def respond(mut db: Db, method: String, target: String) raises -> Tuple[Int, String]:
    """Route one request to (status code, JSON body)."""
    var path = target
    var query = String()
    var qi = target.find("?")
    if qi:
        path = String(target[byte = : qi.value()])
        query = String(target[byte = qi.value() + 1 :])
    if path == "/dbos-healthz" and method == "GET":
        return (200, '{"status":"healthy"}')
    if path == "/workflows" and method == "GET":
        return (
            200,
            workflows_json(
                db,
                _query_param(query, "status", ""),
                _query_param(query, "queue", ""),
                _query_param(query, "name", ""),
                Int(_query_param(query, "limit", "100")),
                _query_param(query, "executor", ""),
                _query_param(query, "app_version", ""),
                _query_param(query, "parent_id", ""),
                Int(_query_param(query, "start_ms", "0")),
                Int(_query_param(query, "end_ms", "0")),
                Int(_query_param(query, "offset", "0")),
            ),
        )
    if path.startswith("/workflows/"):
        var parts = List[String]()
        for p in String(path[byte = 11 :]).split("/"):
            parts.append(String(p))
        var id = parts[0]
        if len(parts) == 1 and method == "GET":
            var j = workflow_json(db, id)
            if j:
                return (200, j.value())
            return (404, '{"error":"unknown workflow"}')
        if len(parts) == 2 and parts[1] == "steps" and method == "GET":
            return (200, steps_json(db, id))
        if len(parts) == 2 and parts[1] == "events" and method == "GET":
            return (200, events_json(db, id))
        if len(parts) == 2 and parts[1] == "cancel" and method == "POST":
            var ok = cancel_workflow(db, id)
            return (200 if ok else 409, '{"ok":' + ("true" if ok else "false") + "}")
        if len(parts) == 2 and parts[1] == "resume" and method == "POST":
            var ok = requeue_workflow(db, id, _query_param(query, "executor", "local"))
            return (200 if ok else 409, '{"ok":' + ("true" if ok else "false") + "}")
    return (404, '{"error":"not found"}')


def _reason(code: Int) -> String:
    if code == 200:
        return "OK"
    if code == 404:
        return "Not Found"
    if code == 409:
        return "Conflict"
    return "Error"


def serve(mut db: Db, port: Int, max_requests: Int = 0) raises:
    var fd = Int(external_call["socket", Int32](Int32(2), Int32(1), Int32(0)))
    if fd < 0:
        raise Error("socket() failed")
    var one = List[Int32](length=1, fill=1)
    _ = external_call["setsockopt", Int32](Int32(fd), Int32(1), Int32(2), Int(one.unsafe_ptr()), Int32(4))
    _ = len(one)
    var addr = List[UInt8](length=16, fill=0)
    addr[0] = 2  # AF_INET (little-endian host)
    addr[2] = UInt8((port >> 8) & 255)
    addr[3] = UInt8(port & 255)
    addr[4] = 127
    addr[7] = 1
    var rc = Int(external_call["bind", Int32](Int32(fd), Int(addr.unsafe_ptr()), Int32(16)))
    _ = len(addr)
    if rc != 0:
        _ = external_call["close", Int32](Int32(fd))
        raise Error("bind() failed on port " + String(port))
    _ = external_call["listen", Int32](Int32(fd), Int32(16))
    var served = 0
    while max_requests <= 0 or served < max_requests:
        var c = Int(external_call["accept", Int32](Int32(fd), 0, 0))
        if c < 0:
            continue
        var buf = List[UInt8](length=8192, fill=0)
        var n = Int(external_call["recv", Int](Int32(c), Int(buf.unsafe_ptr()), 8192, Int32(0)))
        _ = len(buf)
        var req = String(unsafe_from_utf8=Span(buf)[:max(n, 0)])
        var line = String(req.split("\r\n")[0])
        var words = List[String]()
        for w in line.split(" "):
            words.append(String(w))
        var code = 400
        var body = String('{"error":"bad request"}')
        if len(words) >= 2:
            try:
                var r = respond(db, words[0], words[1])
                code = r[0]
                body = r[1]
            except e:
                code = 500
                body = '{"error":' + quote(String(e)) + "}"
        var out = (
            "HTTP/1.0 " + String(code) + " " + _reason(code) + "\r\nContent-Type: application/json\r\nContent-Length: "
            + String(body.byte_length()) + "\r\nConnection: close\r\n\r\n" + body
        )
        var ob = _bytes(out)
        _ = external_call["send", Int](Int32(c), Int(ob.unsafe_ptr()), len(ob), Int32(0))
        _ = len(ob)
        _ = external_call["close", Int32](Int32(c))
        served += 1
    _ = external_call["close", Int32](Int32(fd))
