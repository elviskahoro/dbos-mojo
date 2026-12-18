"""Engine-side span recording. Independent of any OpenTelemetry library: the engine appends finished
spans (`TraceRecord`) to a buffer on the `Db`; `tracing.mojo` converts and exports them with mojo-otel.

Attribute names follow the Python SDK: the original DBOS names (`operationUUID`, `applicationID`, ...) by
default, or `dbos.*` OpenTelemetry-style names with `semconv=True`.
"""
from std.memory import ArcPointer


struct TraceRecord(Copyable, Movable):
    var name: String
    var span_key: String  # unique per span; hashed into the span id
    var parent_key: String  # "" for a root span
    var trace_key: String  # root workflow id; hashed into the trace id, so a whole tree shares one trace
    var start_ns: Int
    var end_ns: Int
    var attr_keys: List[String]
    var attr_values: List[String]
    var error: String  # "" when the operation succeeded

    def __init__(out self, name: String, span_key: String, parent_key: String, trace_key: String):
        self.name = name
        self.span_key = span_key
        self.parent_key = parent_key
        self.trace_key = trace_key
        self.start_ns = 0
        self.end_ns = 0
        self.attr_keys = List[String]()
        self.attr_values = List[String]()
        self.error = String()

    def add(mut self, key: String, value: String):
        self.attr_keys.append(key)
        self.attr_values.append(value)


def _semconv(key: String) -> String:
    if key == "operationUUID":
        return "dbos.operation.workflow_id"
    if key == "operationType":
        return "dbos.operation.type"
    if key == "applicationID":
        return "dbos.application.id"
    if key == "applicationVersion":
        return "dbos.application.version"
    if key == "executorID":
        return "dbos.executor.id"
    if key == "queueName":
        return "dbos.queue.name"
    if key == "authenticatedUser":
        return "dbos.user.name"
    if key == "authenticatedUserRoles":
        return "dbos.user.roles"
    if key == "authenticatedUserAssumedRole":
        return "dbos.user.assumed_role"
    return key


struct TraceBuffer(Movable):
    var enabled: Bool
    var semconv: Bool
    var app_id: String
    var extra_keys: List[String]  # custom attributes added verbatim to every span
    var extra_values: List[String]
    var records: List[TraceRecord]
    var max_records: Int  # oldest are dropped past this, so an unexported buffer cannot grow forever

    def __init__(out self):
        self.enabled = False
        self.semconv = False
        self.app_id = String()
        self.extra_keys = List[String]()
        self.extra_values = List[String]()
        self.records = List[TraceRecord]()
        self.max_records = 100000

    def attr(self, key: String) -> String:
        """Attribute name to emit for the legacy DBOS name `key`."""
        return _semconv(key) if self.semconv else key

    def push(mut self, var r: TraceRecord):
        if len(self.records) >= self.max_records:
            _ = self.records.pop(0)
        self.records.append(r^)

    def drain(mut self) -> List[TraceRecord]:
        var out = self.records^
        self.records = List[TraceRecord]()
        return out^
