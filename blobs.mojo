"""External storage for large payloads.

Values longer than `threshold` bytes are written to a content-addressed file under `dir` and the
database keeps a short reference instead. Reads resolve references transparently. Point `dir` at a
shared or network filesystem to share payloads between executors.
"""
from std.os import makedirs
from std.os.path import exists

comptime _PREFIX = "\x01blob:"


def _fnv64(s: String) -> UInt64:
    var h: UInt64 = 14695981039346656037
    for b in s.as_bytes():
        h = (h ^ UInt64(b)) * 1099511628211
    return h


struct BlobStore(Copyable):
    var dir: String
    var threshold: Int  # 0 disables external storage

    def __init__(out self):
        self.dir = String()
        self.threshold = 0

    def __init__(out self, dir: String, threshold: Int) raises:
        self.dir = dir
        self.threshold = threshold
        makedirs(dir, exist_ok=True)

    def pack(self, s: String) raises -> String:
        if self.threshold <= 0 or s.byte_length() <= self.threshold:
            return s
        var name = String(_fnv64(s)) + "-" + String(s.byte_length())
        var path = self.dir + "/" + name
        if not exists(path):
            var tmp = path + ".tmp" + String(_fnv64(path + s))
            with open(tmp, "w") as f:
                f.write(s)
            _ = rename(tmp, path)
        return _PREFIX + name

    def unpack(self, s: String) raises -> String:
        if not s.startswith(_PREFIX):
            return s
        with open(self.dir + "/" + String(s[byte = _PREFIX.byte_length() :]), "r") as f:
            return f.read()


def rename(src: String, dst: String) raises -> Int:
    from std.ffi import external_call

    var a = List[UInt8]()
    for b in src.as_bytes():
        a.append(b)
    a.append(0)
    var d = List[UInt8]()
    for b in dst.as_bytes():
        d.append(b)
    d.append(0)
    var rc = Int(external_call["rename", Int32](Int(a.unsafe_ptr()), Int(d.unsafe_ptr())))
    _ = len(a)
    _ = len(d)
    return rc
