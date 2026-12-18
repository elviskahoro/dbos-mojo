"""Minimal JSON for flat string data: string lists and string->string objects. Byte-based, no per-character allocation."""
from std.collections import Dict


def _hex(n: Int) -> String:
    var d = "0123456789abcdef"
    return String(d[byte=(n >> 12) & 15 : ((n >> 12) & 15) + 1]) + String(
        d[byte=(n >> 8) & 15 : ((n >> 8) & 15) + 1]
    ) + String(d[byte=(n >> 4) & 15 : ((n >> 4) & 15) + 1]) + String(d[byte=n & 15 : (n & 15) + 1])


def quote(s: String) -> String:
    """JSON string literal. Works on bytes: UTF-8 multi-byte sequences pass through unchanged."""
    var out = List[UInt8]()
    out.append(34)
    for b in s.as_bytes():
        if b == 34:
            out.append(92); out.append(34)
        elif b == 92:
            out.append(92); out.append(92)
        elif b == 10:
            out.append(92); out.append(110)
        elif b == 9:
            out.append(92); out.append(116)
        elif b == 13:
            out.append(92); out.append(114)
        elif b < 32:
            for c in ("\\u" + _hex(Int(b))).as_bytes():
                out.append(c)
        else:
            out.append(b)
    out.append(34)
    return String(unsafe_from_utf8=Span(out))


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
    var s: List[UInt8]
    var i: Int

    def __init__(out self, text: String):
        self.s = List[UInt8]()
        for b in text.as_bytes():
            self.s.append(b)
        self.i = 0

    def ws(mut self):
        while self.i < len(self.s) and (
            self.s[self.i] == 32 or self.s[self.i] == 10 or self.s[self.i] == 9 or self.s[self.i] == 13
        ):
            self.i += 1

    def expect(mut self, c: UInt8) raises:
        self.ws()
        if self.i >= len(self.s) or self.s[self.i] != c:
            raise Error("json: expected '" + chr(Int(c)) + "' at " + String(self.i))
        self.i += 1

    def peek(mut self) -> Int:
        """Next non-space byte, or -1 at end."""
        self.ws()
        if self.i < len(self.s):
            return Int(self.s[self.i])
        return -1

    def _hex4(mut self) raises -> Int:
        if self.i + 4 > len(self.s):
            raise Error("json: bad \\u escape")
        var v = 0
        for _ in range(4):
            var c = Int(self.s[self.i])
            self.i += 1
            if c >= 48 and c <= 57:
                v = v * 16 + c - 48
            elif c >= 97 and c <= 102:
                v = v * 16 + c - 87
            elif c >= 65 and c <= 70:
                v = v * 16 + c - 55
            else:
                raise Error("json: bad \\u escape")
        return v

    def string(mut self) raises -> String:
        self.expect(34)
        var out = List[UInt8]()
        while True:
            if self.i >= len(self.s):
                raise Error("json: unterminated string")
            var c = self.s[self.i]
            self.i += 1
            if c == 34:
                return String(unsafe_from_utf8=Span(out))
            if c != 92:
                out.append(c)
                continue
            if self.i >= len(self.s):
                raise Error("json: unterminated string")
            var e = self.s[self.i]
            self.i += 1
            if e == 110:
                out.append(10)
            elif e == 116:
                out.append(9)
            elif e == 114:
                out.append(13)
            elif e == 98:
                out.append(8)
            elif e == 102:
                out.append(12)
            elif e == 117:
                var cp = self._hex4()
                if cp >= 0xD800 and cp < 0xDC00 and self.i + 1 < len(self.s) and self.s[self.i] == 92 and self.s[self.i + 1] == 117:
                    self.i += 2
                    var lo = self._hex4()
                    cp = 0x10000 + ((cp - 0xD800) << 10) + (lo - 0xDC00)
                for b in chr(cp).as_bytes():
                    out.append(b)
            else:
                out.append(e)  # \" \\ \/ and unknown escapes pass through


def decode_list(text: String) raises -> List[String]:
    var p = _Parser(text)
    var out = List[String]()
    p.expect(91)
    if p.peek() == 93:
        p.i += 1
        return out^
    while True:
        out.append(p.string())
        if p.peek() == 44:
            p.i += 1
        else:
            break
    p.expect(93)
    return out^


def decode_object(text: String) raises -> Dict[String, String]:
    var p = _Parser(text)
    var out = Dict[String, String]()
    p.expect(123)
    if p.peek() == 125:
        p.i += 1
        return out^
    while True:
        var k = p.string()
        p.expect(58)
        out[k] = p.string()
        if p.peek() == 44:
            p.i += 1
        else:
            break
    p.expect(125)
    return out^
