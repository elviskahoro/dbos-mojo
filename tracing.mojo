"""Export the engine's spans through mojo-otel (OTAP or OTLP exporters, or any `SpanExporter`).

    var db = Db("sqlite:/tmp/app.db")
    db.enable_tracing(app_id="orders")
    var engine = Engine(db)
    ...
    var out = TraceExporter(OtapTraceExporter(host, port, resource))   # or InMemorySpanExporter()
    _ = out.export(db)         # call periodically and before exit; ships and flushes what was recorded

Needs the mojo-otel package on the include path (`-I <dir containing mojo_otel>`); the rest of dbos-mojo does
not. Span and trace ids are hashes of the span key and root workflow id, so a workflow, its steps and its
child workflows form one trace, and a workflow resumed after a crash joins the same trace.
"""
from mojo_otel.sdk.tracer import SpanExporter
from mojo_otel.sdk.trace import Span, SpanKind, Status, StatusCode
from mojo_otel.sdk.types import AnyValue, KeyValue, Scope
from db import Db
from trace import TraceRecord


def _fnv(s: String, seed: UInt64) -> UInt64:
    var h: UInt64 = seed
    for b in s.as_bytes():
        h = (h ^ UInt64(b)) * 1099511628211
    # final avalanche so nearby keys differ in every byte
    h ^= h >> 33
    h *= 0xFF51AFD7ED558CCD
    h ^= h >> 33
    return h


def _id(key: String, n: Int) -> List[UInt8]:
    var out = List[UInt8]()
    var k = 0
    while len(out) < n:
        var h = _fnv(key, 14695981039346656037 + UInt64(k) * 0x9E3779B97F4A7C15)
        for i in range(8):
            if len(out) < n:
                out.append(UInt8((h >> UInt64(i * 8)) & 255))
        k += 1
    # an all-zero id is invalid in OpenTelemetry
    var any = False
    for b in out:
        if b != 0:
            any = True
    if not any:
        out[0] = 1
    return out^


def to_span(r: TraceRecord) -> Span:
    var s = Span(r.name, _id(r.trace_key, 16), _id(r.span_key, 8), SpanKind.INTERNAL)
    if r.parent_key != "":
        s.parent_span_id = _id(r.parent_key, 8)
    s.start_time_unix_nano = UInt64(r.start_ns)
    s.end_time_unix_nano = UInt64(r.end_ns)
    for i in range(len(r.attr_keys)):
        s.attributes.append(KeyValue(r.attr_keys[i], AnyValue(r.attr_values[i])))
    if r.error != "":
        s.status = Status(StatusCode.ERROR, r.error)
    s.flags = 1
    s.scope = Scope("dbos-tracer", "")
    s.has_scope = True
    return s^


struct TraceExporter[E: SpanExporter](Movable):
    var exporter: Self.E

    def __init__(out self, var exporter: Self.E):
        self.exporter = exporter^

    def export(mut self, mut db: Db) raises -> Int:
        """Send every span recorded since the last call and flush the exporter. Returns the count."""
        var records = db.trace[].drain()
        for r in records:
            self.exporter.emit(to_span(r))
        if len(records) > 0:
            self.exporter.flush()
        return len(records)

    def shutdown(mut self) raises:
        self.exporter.shutdown()
