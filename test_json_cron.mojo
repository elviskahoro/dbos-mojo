from std.testing import assert_equal, assert_true, assert_raises
from std.collections import Dict
from json import encode_list, decode_list, encode_object, decode_object
from cron import Cron, days_from_civil

def test_json() raises:
    var l = List[String]()
    l.append('a"b'); l.append("x\ny\\"); l.append("")
    var back = decode_list(encode_list(l))
    assert_equal(len(back), 3)
    assert_equal(back[0], 'a"b'); assert_equal(back[1], "x\ny\\"); assert_equal(back[2], "")
    var d = Dict[String, String]()
    d["k"] = "v\t1"; d["a"] = "é"
    assert_equal(encode_object(d), '{"a":"é","k":"v\\t1"}')
    var d2 = decode_object(encode_object(d))
    assert_equal(d2["k"], "v\t1"); assert_equal(d2["a"], "é")
    assert_equal(len(decode_list("[]")), 0)
    with assert_raises():
        _ = decode_list("[1]")
    assert_equal(decode_list('["\\u00e9\\ud83d\\ude00"]')[0], "é😀")
    var c = List[String]()
    c.append("a\x01b")
    assert_equal(encode_list(c), '["a\\u0001b"]')
    assert_equal(decode_list(encode_list(c))[0], "a\x01b")

def test_cron() raises:
    var t0 = days_from_civil(2026, 12, 17) * 86400  # Thursday 00:00 UTC
    assert_equal(t0, 1797465600)
    assert_equal(len(Cron("*/15 * * * *").ticks_between(t0 - 1, t0 + 3600 - 1)), 4)
    var daily = Cron("30 9 * * *").ticks_between(t0 - 1, t0 + 2 * 86400 - 1)
    assert_equal(len(daily), 2)
    assert_equal(daily[0], t0 + 9 * 3600 + 1800)
    # Fridays (5) at noon: 2026-12-18 is Friday
    var fri = Cron("0 12 * * 5").ticks_between(t0, t0 + 7 * 86400)
    assert_equal(len(fri), 1)
    assert_equal(fri[0], t0 + 86400 + 12 * 3600)
    assert_equal(len(Cron("0 0 1 1 *").ticks_between(t0, t0 + 366 * 86400)), 1)
    assert_equal(len(Cron("0,30 8-9 * * *").ticks_between(t0 - 1, t0 + 86400 - 1)), 4)
    with assert_raises():
        _ = Cron("* * *")
    with assert_raises():
        _ = Cron("61 * * * *")

def main() raises:
    test_json()
    test_cron()
    print("ok")
