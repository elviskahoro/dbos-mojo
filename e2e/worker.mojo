"""End-to-end worker driven by e2e.sh: real processes, real kills, real sockets."""
from std.ffi import external_call
from std.os import getenv
from std.sys import argv
from std.os.path import exists
from db import Db
from engine import Engine, Ctx
from value import P, now_ms, sleep_ms
from tracing import TraceExporter
from mojo_otel.otlp.http_trace_exporter import HttpTraceExporter
from mojo_otel.sdk.types import AnyValue, KeyValue, Resource


def count(tag: String) raises -> String:
    """Side effect: count how many times each (workflow, step) really ran."""
    var d = Db(getenv("E2E_DB", ""))
    _ = d.execute(
        "INSERT INTO object_state VALUES('runs','x',?,'1') ON CONFLICT(name,id,key) DO UPDATE SET"
        " value=CAST(CAST(object_state.value AS INTEGER)+1 AS TEXT)",
        P(tag),
    )
    sleep_ms(15)
    return "done-" + tag


def s1(arg: String) raises -> String:
    return count(arg + ".1")


def s2(arg: String) raises -> String:
    return count(arg + ".2")


def s3(arg: String) raises -> String:
    return count(arg + ".3")


def three(mut ctx: Ctx, input: String) raises -> String:
    var die = getenv("DIE_AFTER", "")
    _ = ctx.step("one", s1, input)
    if die == "1":
        _ = external_call["kill", Int32](external_call["getpid", Int32](), Int32(9))
    _ = ctx.step("two", s2, input)
    if die == "2":
        _ = external_call["kill", Int32](external_call["getpid", Int32](), Int32(9))
    return ctx.step("three", s3, input)


def mk(db: Db, exec: String) -> Engine:
    var e = Engine(db, exec)
    e.register("three", three)
    return e^


def main() raises:
    var a = argv()
    var url = getenv("E2E_DB", "")
    var db = Db(url)
    var mode = String(a[1])
    if mode == "crash":
        var e = mk(db, "w1")
        _ = e.start("three", String(a[2]), String(a[2]))
    elif mode == "recover":
        var e = mk(db, "w1")
        print("recovered", e.recover())
    elif mode == "enqueue":
        var e = mk(db, "enq")
        for i in range(Int(String(a[3]))):
            e.enqueue(String(a[2]), "three", "q" + String(i), "q" + String(i))
    elif mode == "dispatch":
        var e = mk(db, String(a[3]))
        # barrier: signal ready, then wait for the go file so every dispatcher starts together
        with open("/tmp/e2e_ready_" + String(a[3]), "w") as f:
            f.write("1")
        while not exists("/tmp/e2e_go"):
            sleep_ms(2)
        var total = 0
        var idle = 0
        while idle < 3:
            var n = e.dispatch(String(a[2]), max_tasks=3)
            total += n
            idle = idle + 1 if n == 0 else 0
            if n == 0:
                sleep_ms(30)
        print("ran", total)
    elif mode == "trace":
        db.enable_tracing(app_id="e2e")
        var e = mk(db, "tracer")
        _ = e.start("three", String(a[2]), String(a[2]))
        var res = Resource()
        res.attributes.append(KeyValue("service.name", AnyValue("dbos-mojo-e2e")))
        var out = TraceExporter(HttpTraceExporter(String(a[3]), res))
        print("exported", out.export(db))
