from std.testing import assert_equal, assert_true
from std.collections import Dict
from mojo_otel.sdk.tracer import InMemorySpanExporter
from mojo_otel.sdk.trace import Span
from db import Db
from engine import Engine, Ctx
from tracing import TraceExporter
from value import P


def step_ok(arg: String) raises -> String:
    return "ok:" + arg


def step_bad(arg: String) raises -> String:
    raise Error("boom")


def kid(mut ctx: Ctx, input: String) raises -> String:
    return ctx.step("kid-step", step_ok, input)


def parent(mut ctx: Ctx, input: String) raises -> String:
    var a = ctx.step("first", step_ok, "a")
    var k = ctx.start_child("kid", "k")
    try:
        _ = ctx.step("second", step_bad, "b")
    except:
        pass
    ctx.sleep(1)
    return a + k


def attr(s: Span, key: String) -> String:
    for kv in s.attributes:
        if kv.key == key:
            return kv.value.s
    return ""


def main() raises:
    var d = Db("sqlite::memory:")
    d.enable_tracing(app_id="app1")
    var e = Engine(d, "exec1", "v7")
    e.register("parent", parent)
    e.register("kid", kid)
    _ = e.start("parent", "p1", "")
    var mem = InMemorySpanExporter()
    var spans = mem.spans
    var out = TraceExporter(mem^)
    var n = out.export(d)
    assert_equal(n, len(spans[]))
    # parent: first, child workflow (+ its step), second, sleep ; plus the parent workflow span itself
    var by_name = Dict[String, Int]()
    for i in range(len(spans[])):
        by_name[spans[][i].name] = i
    for name in ["parent", "first", "kid", "kid-step", "second", "DBOS.sleep"]:
        assert_true(name in by_name)
    ref pw = spans[][by_name["parent"]]
    ref kw = spans[][by_name["kid"]]
    ref ks = spans[][by_name["kid-step"]]
    ref second = spans[][by_name["second"]]
    assert_equal(attr(pw, "operationType"), "workflow")
    assert_equal(attr(pw, "operationUUID"), "p1")
    assert_equal(attr(pw, "applicationID"), "app1")
    assert_equal(attr(pw, "applicationVersion"), "v7")
    assert_equal(attr(pw, "executorID"), "exec1")
    assert_equal(attr(spans[][by_name["first"]], "operationType"), "step")
    assert_equal(attr(spans[][by_name["DBOS.sleep"]], "operationType"), "sleep")
    # one trace for the whole tree; parent links: step -> workflow, child workflow -> parent workflow
    assert_true(pw.trace_id == kw.trace_id)
    assert_true(pw.trace_id == ks.trace_id)
    assert_true(len(pw.parent_span_id) == 0)
    assert_true(kw.parent_span_id == pw.span_id)
    assert_true(ks.parent_span_id == kw.span_id)
    assert_true(spans[][by_name["first"]].parent_span_id == pw.span_id)
    assert_equal(second.status.code, 2)  # the failed step is an error span
    assert_true(pw.end_time_unix_nano >= pw.start_time_unix_nano)
    assert_equal(out.export(d), 0)  # drained
    # semconv names and custom attributes
    var d2 = Db("sqlite::memory:")
    d2.enable_tracing(app_id="app2", semconv=True, attr_keys=["team"], attr_values=["core"])
    var e2 = Engine(d2, "exec2")
    e2.register("kid", kid)
    _ = e2.start("kid", "s1", "x")
    var mem2 = InMemorySpanExporter()
    var spans2 = mem2.spans
    var out2 = TraceExporter(mem2^)
    _ = out2.export(d2)
    var w = spans2[][len(spans2[]) - 1].copy()
    assert_equal(w.name, "kid")
    assert_equal(attr(w, "dbos.operation.workflow_id"), "s1")
    assert_equal(attr(w, "dbos.application.id"), "app2")
    assert_equal(attr(w, "dbos.executor.id"), "exec2")
    assert_equal(attr(w, "team"), "core")
    assert_equal(attr(w, "operationUUID"), "")
    print("ok")
