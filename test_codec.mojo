from std.testing import assert_equal, assert_true, assert_raises
from std.python import Python
from codec import Codec, IntC, FloatC, BoolC, StringC
from db import Db
from journal import Journal
from durable import Workflow, DurableObject
from json import encode_list, decode_list

@fieldwise_init
struct Point(Copyable):
    var x: Int
    var label: String

struct PointC(Codec):
    comptime T = Point

    @staticmethod
    def encode(v: Point) -> String:
        var l = List[String]()
        l.append(String(v.x))
        l.append(v.label)
        return encode_list(l)

    @staticmethod
    def decode(s: String) raises -> Point:
        var l = decode_list(s)
        if len(l) != 2:
            raise Error("bad Point")
        return Point(Int(l[0]), l[1])

def url() raises -> String:
    var u = String(Python.import_module("os").environ.get("DBOS_TEST_URL", ""))
    return u if u != "" else "sqlite:/tmp/dbos_mojo_codec.db"

def test_typed() raises:
    var db = Db(url())
    _ = db.execute("DELETE FROM object_state", Python.tuple())
    _ = db.execute("DELETE FROM step_output", Python.tuple())
    var o = DurableObject("Typed", "1")
    o.set_as[IntC](db, "n", -7)
    o.set_as[FloatC](db, "f", 2.5)
    o.set_as[BoolC](db, "b", True)
    o.set_as[StringC](db, "s", "a\tb")
    o.set_as[PointC](db, "p", Point(3, 'q"uote'))
    assert_equal(o.get_as[IntC](db, "n").value(), -7)
    assert_equal(o.get_as[FloatC](db, "f").value(), 2.5)
    assert_true(o.get_as[BoolC](db, "b").value())
    assert_equal(o.get_as[StringC](db, "s").value(), "a\tb")
    var p = o.get_as[PointC](db, "p").value().copy()
    assert_equal(p.x, 3)
    assert_equal(p.label, 'q"uote')
    assert_false_missing(o, db)
    with assert_raises():
        _ = o.get_as[IntC](db, "s")   # text stored, int requested
    with assert_raises():
        _ = o.get_as[BoolC](db, "n")

def assert_false_missing(o: DurableObject, db: Db) raises:
    assert_true(not o.get_as[IntC](db, "missing"))

def test_typed_step_replay() raises:
    var db = Db(url())
    var o = DurableObject("Typed", "2")
    for _ in range(2):  # second pass is a replay of the same workflow id
        var wf = Workflow("typed-wf")
        o.set_step_as[IntC](db, wf, "count", 5)
    assert_equal(o.get_as[IntC](db, "count").value(), 5)
    # replay must not overwrite a value changed later by someone else
    o.set_as[IntC](db, "count", 99)
    var wf = Workflow("typed-wf")
    o.set_step_as[IntC](db, wf, "count", 5)
    assert_equal(o.get_as[IntC](db, "count").value(), 99)

def main() raises:
    test_typed()
    test_typed_step_replay()
    print("ok")
