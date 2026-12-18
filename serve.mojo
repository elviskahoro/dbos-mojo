"""Run the admin server: `mojo run serve.mojo <port> [max_requests]`, database from $DBOS_DATABASE_URL."""
from std.os import getenv
from std.sys import argv
from db import Db
from server import serve


def main() raises:
    var a = argv()
    var url = getenv("DBOS_DATABASE_URL", "")
    if url == "" or len(a) < 2:
        raise Error("usage: DBOS_DATABASE_URL=... mojo run serve.mojo <port> [max_requests]")
    var db = Db(url)
    serve(db, Int(String(a[1])), Int(String(a[2])) if len(a) > 2 else 0)
