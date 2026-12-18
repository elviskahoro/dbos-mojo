"""The dbos-mojo command line: inspect and manage workflows in a database.

    mojo run cli.mojo [--] [--db URL] <command> [args]   (or `mojo build cli.mojo -o dbos` where a C linker exists)

URL comes from --db or $DBOS_DATABASE_URL (sqlite:<path> or postgresql://...).

    list [--status S] [--queue Q] [--name N] [--executor E] [--app-version V] [--parent ID]
         [--start-ms T] [--end-ms T] [--limit N] [--offset N]   workflows as JSON
    get <id>                                               one workflow with input/output/error
    steps <id>                                             recorded steps
    cancel <id>                                            cancel (and its children)
    resume <id> [--executor E]                             make runnable again (executor's recover() runs it)
    delete <id>...                                         delete finished workflows and their data
    gc [--older-than-ms T] [--keep N]                      retention: delete finished workflows older than T (epoch ms) / beyond the newest N
    schema                                                 print the schema version
"""
from std.os import getenv
from std.sys import argv
from admin import workflows_json, workflow_json, steps_json, cancel_workflow, requeue_workflow, delete_workflows, garbage_collect
from db import Db


def usage() -> String:
    return (
        "usage: cli.mojo [--db URL] list|get|steps|cancel|resume|delete|gc|schema ...\n"
        "  list [--status S] [--queue Q] [--name N] [--limit N]\n"
        "  get <id> | steps <id> | cancel <id> | resume <id> [--executor E] | schema"
    )


def opt(rest: List[String], name: String, default: String) -> String:
    for j in range(len(rest) - 1):
        if rest[j] == name:
            return rest[j + 1]
    return default


def main() raises:
    var a = List[String]()
    for i in range(1, len(argv())):
        a.append(String(argv()[i]))
    var url = getenv("DBOS_DATABASE_URL", "")
    var rest = List[String]()
    var i = 0
    while i < len(a):
        if a[i] == "--":
            i += 1
        elif a[i] == "--db" and i + 1 < len(a):
            url = a[i + 1]
            i += 2
        else:
            rest.append(a[i])
            i += 1
    if len(rest) == 0 or url == "":
        print(usage())
        raise Error("missing command or database url")
    var db = Db(url)
    var cmd = rest[0]

    if cmd == "list":
        print(workflows_json(
            db, opt(rest, "--status", ""), opt(rest, "--queue", ""), opt(rest, "--name", ""),
            Int(opt(rest, "--limit", "100")), opt(rest, "--executor", ""), opt(rest, "--app-version", ""),
            opt(rest, "--parent", ""), Int(opt(rest, "--start-ms", "0")), Int(opt(rest, "--end-ms", "0")),
            Int(opt(rest, "--offset", "0")),
        ))
    elif cmd == "get" and len(rest) > 1:
        var j = workflow_json(db, rest[1])
        if not j:
            raise Error("unknown workflow " + rest[1])
        print(j.value())
    elif cmd == "steps" and len(rest) > 1:
        print(steps_json(db, rest[1]))
    elif cmd == "cancel" and len(rest) > 1:
        print("cancelled" if cancel_workflow(db, rest[1]) else "not cancellable")
    elif cmd == "resume" and len(rest) > 1:
        print("resumable" if requeue_workflow(db, rest[1], opt(rest, "--executor", "local")) else "not resumable")
    elif cmd == "delete" and len(rest) > 1:
        var ids = List[String]()
        for j in range(1, len(rest)):
            ids.append(rest[j])
        print(delete_workflows(db, ids))
    elif cmd == "gc":
        print(garbage_collect(db, Int(opt(rest, "--older-than-ms", "0")), Int(opt(rest, "--keep", "0"))))
    elif cmd == "schema":
        print(db.schema_version())
    else:
        print(usage())
        raise Error("bad command: " + cmd)
