"""Typed values for durable objects.

A `Codec` maps a Mojo type `C.T` to the string stored in the database. Built-ins: `StringC`,
`IntC`, `FloatC`, `BoolC`. Define your own for structs, e.g. via `json.encode_list`:

    struct PointC(Codec):
        comptime T = Point
        @staticmethod
        def encode(v: Point) -> String: ...
        @staticmethod
        def decode(s: String) raises -> Point: ...

Decoding raises on malformed data, so a corrupt or mistyped value is an error, not garbage.
"""


trait Codec:
    comptime T: Copyable & Deinitable

    @staticmethod
    def encode(v: Self.T) -> String: ...

    @staticmethod
    def decode(s: String) raises -> Self.T: ...


struct StringC(Codec):
    comptime T = String

    @staticmethod
    def encode(v: String) -> String:
        return v

    @staticmethod
    def decode(s: String) raises -> String:
        return s


struct IntC(Codec):
    comptime T = Int

    @staticmethod
    def encode(v: Int) -> String:
        return String(v)

    @staticmethod
    def decode(s: String) raises -> Int:
        return Int(s)


struct FloatC(Codec):
    comptime T = Float64

    @staticmethod
    def encode(v: Float64) -> String:
        return String(v)

    @staticmethod
    def decode(s: String) raises -> Float64:
        return Float64(s)


struct BoolC(Codec):
    comptime T = Bool

    @staticmethod
    def encode(v: Bool) -> String:
        return "true" if v else "false"

    @staticmethod
    def decode(s: String) raises -> Bool:
        if s == "true":
            return True
        if s == "false":
            return False
        raise Error("not a bool: '" + s + "'")


struct Key[C: Codec](Copyable):
    """A key bound to its codec: `comptime Count = Key[IntC]("count")`-style declarations make every
    read and write of that key use the same type, checked at compile time."""

    var name: String

    def __init__(out self, name: String):
        self.name = name
