"""Append-only journal: the durable store. One record per line, tab-separated."""
from std.collections import Dict, List
from store import Store


def escape(s: String) -> String:
    var out = String()
    for c in s.codepoint_slices():
        if c == "\\":
            out += "\\\\"
        elif c == "\t":
            out += "\\t"
        elif c == "\n":
            out += "\\n"
        else:
            out += c
    return out^


def unescape(s: String) -> String:
    var out = String()
    var esc = False
    for c in s.codepoint_slices():
        if esc:
            if c == "t":
                out += "\t"
            elif c == "n":
                out += "\n"
            else:
                out += c
            esc = False
        elif c == "\\":
            esc = True
        else:
            out += c
    return out^


struct Journal(Movable, Store):
    """Records: S=object set, C=object clear, X=clear all, W=step output."""

    var path: String
    var objects: Dict[String, String]  # "name\tid\tkey" -> value
    var steps: Dict[String, String]  # "workflow\tstep" -> output

    def __init__(out self, path: String) raises:
        self.path = path
        self.objects = Dict[String, String]()
        self.steps = Dict[String, String]()
        self._replay()

    def _replay(mut self) raises:
        var text: String
        try:
            with open(self.path, "r") as f:
                text = f.read()
        except:
            return  # no journal yet
        for line in text.split("\n"):
            if line.byte_length() == 0:
                continue
            var p = line.split("\t")
            var op = String(p[0])
            if op == "S":
                self.objects[self._okey(String(p[1]), String(p[2]), String(p[3]))] = unescape(String(p[4]))
            elif op == "C":
                _ = self.objects.pop(self._okey(String(p[1]), String(p[2]), String(p[3])), String())
            elif op == "X":
                self._drop_prefix(String(p[1]) + "\t" + String(p[2]) + "\t")
            elif op == "W":
                self.steps[String(p[1]) + "\t" + String(p[2])] = unescape(String(p[3]))

    def _okey(self, name: String, oid: String, key: String) -> String:
        return name + "\t" + oid + "\t" + key

    def _drop_prefix(mut self, prefix: String) raises:
        var dead = List[String]()
        for e in self.objects.items():
            if e.key.startswith(prefix):
                dead.append(e.key)
        for k in dead:
            _ = self.objects.pop(k, String())

    def _append(self, line: String) raises:
        # One write per record: a record is durable whole or absent.
        with open(self.path, "a") as f:
            f.write(line + "\n")

    def set(mut self, name: String, oid: String, key: String, value: String) raises:
        self._append("S\t" + name + "\t" + oid + "\t" + key + "\t" + escape(value))
        self.objects[self._okey(name, oid, key)] = value

    def get(self, name: String, oid: String, key: String) raises -> Optional[String]:
        var k = self._okey(name, oid, key)
        if k in self.objects:
            return self.objects[k]
        return None

    def clear(mut self, name: String, oid: String, key: String) raises:
        self._append("C\t" + name + "\t" + oid + "\t" + key)
        _ = self.objects.pop(self._okey(name, oid, key), String())

    def clear_all(mut self, name: String, oid: String) raises:
        self._append("X\t" + name + "\t" + oid)
        self._drop_prefix(name + "\t" + oid + "\t")

    def keys(self, name: String, oid: String) raises -> List[String]:
        var prefix = name + "\t" + oid + "\t"
        var out = List[String]()
        for e in self.objects.items():
            if e.key.startswith(prefix):
                out.append(String(e.key[byte=prefix.byte_length():]))
        sort(out)
        return out^

    def record_step(mut self, wf: String, step: Int, output: String) raises:
        self._append("W\t" + wf + "\t" + String(step) + "\t" + escape(output))
        self.steps[wf + "\t" + String(step)] = output

    def step_output(self, wf: String, step: Int) raises -> Optional[String]:
        var k = wf + "\t" + String(step)
        if k in self.steps:
            try:
                return self.steps[k]
            except:
                return None
        return None

    def begin(mut self) raises:
        pass

    def commit(mut self) raises:
        pass

    def rollback(mut self) raises:
        pass
