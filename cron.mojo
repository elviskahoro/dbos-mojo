"""5-field cron (minute hour day-of-month month day-of-week), UTC. Supports *, */n, a-b, a-b/n, a,b."""


def _parse_field(spec: String, lo: Int, hi: Int) raises -> List[Bool]:
    var ok = List[Bool]()
    for _ in range(hi + 1):
        ok.append(False)
    for part in spec.split(","):
        var step = 1
        var range_s = String(part)
        if "/" in part:
            var sp = part.split("/")
            range_s = String(sp[0])
            step = Int(sp[1])
        var a = lo
        var b = hi
        if range_s != "*":
            if "-" in range_s:
                var r = range_s.split("-")
                a = Int(r[0])
                b = Int(r[1])
            else:
                a = Int(range_s)
                b = a if step == 1 else hi
        if a < lo or b > hi or a > b or step < 1:
            raise Error("cron: bad field '" + spec + "'")
        var v = a
        while v <= b:
            ok[v] = True
            v += step
    return ok^


def days_from_civil(y: Int, m: Int, d: Int) -> Int:
    var yy = y - 1 if m <= 2 else y
    var era = (yy if yy >= 0 else yy - 399) // 400
    var yoe = yy - era * 400
    var mp = (m + 9) % 12
    var doy = (153 * mp + 2) // 5 + d - 1
    var doe = yoe * 365 + yoe // 4 - yoe // 100 + doy
    return era * 146097 + doe - 719468


def civil_from_days(z0: Int) -> Tuple[Int, Int, Int]:
    var z = z0 + 719468
    var era = (z if z >= 0 else z - 146096) // 146097
    var doe = z - era * 146097
    var yoe = (doe - doe // 1460 + doe // 36524 - doe // 146096) // 365
    var y = yoe + era * 400
    var doy = doe - (365 * yoe + yoe // 4 - yoe // 100)
    var mp = (5 * doy + 2) // 153
    var d = doy - (153 * mp + 2) // 5 + 1
    var m = mp + 3 if mp < 10 else mp - 9
    return (y + 1 if m <= 2 else y, m, d)


struct Cron(Copyable):
    var minute: List[Bool]
    var hour: List[Bool]
    var dom: List[Bool]
    var month: List[Bool]
    var dow: List[Bool]
    var dom_star: Bool
    var dow_star: Bool

    def __init__(out self, expr: String) raises:
        var f = expr.split()
        if len(f) != 5:
            raise Error("cron: need 5 fields, got '" + expr + "'")
        self.minute = _parse_field(String(f[0]), 0, 59)
        self.hour = _parse_field(String(f[1]), 0, 23)
        self.dom = _parse_field(String(f[2]), 1, 31)
        self.month = _parse_field(String(f[3]), 1, 12)
        var dw = _parse_field(String(f[4]), 0, 7)
        dw[0] = dw[0] or dw[7]  # 7 is Sunday too
        self.dow = dw^
        self.dom_star = f[2].startswith("*")
        self.dow_star = f[4].startswith("*")

    def matches(self, epoch_s: Int) -> Bool:
        var days = epoch_s // 86400
        var secs = epoch_s - days * 86400
        var cd = civil_from_days(days)
        var weekday = (days + 4) % 7  # 1970-01-01 was a Thursday
        if not (self.minute[(secs % 3600) // 60] and self.hour[secs // 3600]):
            return False
        if not self.month[cd[1]]:
            return False
        var dom_ok = self.dom[cd[2]]
        var dow_ok = self.dow[weekday]
        # POSIX: if both day fields are restricted, either may match.
        if not self.dom_star and not self.dow_star:
            return dom_ok or dow_ok
        return dom_ok and dow_ok

    def ticks_between(self, after_s: Int, upto_s: Int) -> List[Int]:
        """Minute-aligned fire times t with after_s < t <= upto_s."""
        var out = List[Int]()
        var t = (after_s // 60 + 1) * 60
        while t <= upto_s:
            if self.matches(t):
                out.append(t)
            t += 60
        return out^
