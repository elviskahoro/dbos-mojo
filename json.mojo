"""Minimal JSON for flat string data: string lists and string->string objects."""
from std.collections import Dict


def quote(s: String) -> String:
    var out = String('"')
    for c in s.codepoint_slices():
        if c == '"':
            out += '\\"'
        elif c == "\\":
            out += "\\\\"
        elif c == "\n":
            out += "\\n"
        elif c == "\t":
            out += "\\t"
        elif c == "\r":
            out += "\\r"
        else:
            out += c
    return out + '"'


def encode_list(items: List[String]) -> String:
    var out = String("[")
    for i in range(len(items)):
        if i > 0:
            out += ","
        out += quote(items[i])
    return out + "]"


def encode_object(d: Dict[String, String]) raises -> String:
    var keys = List[String]()
    for e in d.items():
        keys.append(e.key)
    sort(keys)
    var out = String("{")
    for i in range(len(keys)):
        if i > 0:
            out += ","
        out += quote(keys[i]) + ":" + quote(d[keys[i]])
    return out + "}"


struct _Parser:
    var s: List[String]  # code points
    var i: Int

    def __init__(out self, text: String):
        self.s = List[String]()
        for c in text.codepoint_slices():
            self.s.append(String(c))
        self.i = 0

    def ws(mut self):
        while self.i < len(self.s) and (
            self.s[self.i] == " " or self.s[self.i] == "\n" or self.s[self.i] == "\t"
        ):
            self.i += 1

    def expect(mut self, c: String) raises:
        self.ws()
        if self.i >= len(self.s) or self.s[self.i] != c:
            raise Error("json: expected '" + c + "' at " + String(self.i))
        self.i += 1

    def peek(mut self) -> String:
        self.ws()
        if self.i < len(self.s):
            return self.s[self.i]
        return ""

    def string(mut self) raises -> String:
        self.expect('"')
        var out = String()
        while True:
            if self.i >= len(self.s):
                raise Error("json: unterminated string")
            var c = self.s[self.i]
            self.i += 1
            if c == '"':
                return out^
            if c == "\\":
                var e = self.s[self.i]
                self.i += 1
                if e == "n":
                    out += "\n"
                elif e == "t":
                    out += "\t"
                elif e == "r":
                    out += "\r"
                else:
                    out += e
            else:
                out += c


def decode_list(text: String) raises -> List[String]:
    var p = _Parser(text)
    var out = List[String]()
    p.expect("[")
    if p.peek() == "]":
        p.i += 1
        return out^
    while True:
        out.append(p.string())
        if p.peek() == ",":
            p.i += 1
        else:
            break
    p.expect("]")
    return out^


def decode_object(text: String) raises -> Dict[String, String]:
    var p = _Parser(text)
    var out = Dict[String, String]()
    p.expect("{")
    if p.peek() == "}":
        p.i += 1
        return out^
    while True:
        var k = p.string()
        p.expect(":")
        out[k] = p.string()
        if p.peek() == ",":
            p.i += 1
        else:
            break
    p.expect("}")
    return out^
