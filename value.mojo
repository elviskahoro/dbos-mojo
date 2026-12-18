"""SQL values and a native clock; no Python.

`Value` is NULL, an integer or text. Strings and Ints convert implicitly, so
`P(wf_id, 3, "x")` builds a parameter list.
"""
from std.time import time_function, sleep
from std.ffi import external_call


struct Value(Copyable, Movable):
    var kind: Int  # 0 NULL, 1 integer, 2 text
    var i: Int
    var s: String

    def __init__(out self):
        self.kind = 0
        self.i = 0
        self.s = String()

    @implicit
    def __init__(out self, v: Int):
        self.kind = 1
        self.i = v
        self.s = String()

    @implicit
    def __init__(out self, v: String):
        self.kind = 2
        self.i = 0
        self.s = v

    @implicit
    def __init__(out self, v: StringLiteral):
        self.kind = 2
        self.i = 0
        self.s = String(v)

    def is_null(self) -> Bool:
        return self.kind == 0

    def text(self) -> String:
        """Text form; NULL is the empty string."""
        if self.kind == 1:
            return String(self.i)
        return self.s

    def int(self) raises -> Int:
        if self.kind == 1:
            return self.i
        if self.kind == 2:
            return Int(self.s)
        return 0


comptime Row = List[Value]
comptime Rows = List[List[Value]]


def P(*vs: Value) -> List[Value]:
    """Parameter list."""
    var out = List[Value]()
    for v in vs:
        out.append(v.copy())
    return out^


def now_ns() -> Int:
    """Wall-clock nanoseconds since the Unix epoch (clock_gettime(CLOCK_REALTIME))."""
    var ts = List[Int](length=2, fill=0)
    _ = external_call["clock_gettime", Int32](Int32(0), Int(ts.unsafe_ptr()))
    return ts[0] * 1_000_000_000 + ts[1]


def now_ms() -> Int:
    return now_ns() // 1_000_000


def sleep_ms(ms: Int):
    if ms > 0:
        sleep(Float64(ms) / 1000.0)
