from std.testing import assert_equal
from db import Db
from std.python import Python
from durable import Workflow, DurableObject

def url(path: String) raises -> String:
    # DBOS_TEST_URL selects Postgres; default is a Turso file per test.
    var u = Python.import_module("os").environ.get("DBOS_TEST_URL", "")
    return String(u) if String(u) != "" else "sqlite:" + path

def reset(path: String) raises:
    var d = Db(url(path))
    _ = d.execute("DELETE FROM object_state", Python.tuple())
    _ = d.execute("DELETE FROM step_output", Python.tuple())

def run(path: String, crash_after: Int) raises -> Int:
    var s = Db(url(path))
    var wf = Workflow("order-1")
    var obj = DurableObject("Counter", "c1")
    var last = 0
    for i in range(3):
        if i == crash_after:
            return -1
        last = obj.incr_step(s, wf, "n")
    obj.set_step(s, wf, "status", "done")
    return last

def test_resume() raises:
    var p = "/tmp/dbos_mojo_turso.db"
    reset(p)
    assert_equal(run(p, 2), -1)
    assert_equal(run(p, 99), 3)
    assert_equal(run(p, 99), 3)
    var s = Db(url(p))
    var obj = DurableObject("Counter", "c1")
    assert_equal(obj.get(s, "n"), "3")
    assert_equal(obj.get(s, "status"), "done")
    assert_equal(len(obj.keys(s)), 2)
    obj.clear(s, "status")
    assert_equal(len(Db(url(p)).keys("Counter", "c1")), 1)

def test_uncommitted_tx_lost_on_crash() raises:
    var p = "/tmp/dbos_mojo_turso_tx.db"
    reset(p)
    var s = Db(url(p))
    s.begin()
    s.set("O", "1", "k", "v")
    s.record_step("wf", 0, "x")
    # crash before commit: nothing may be visible after reopen
    assert_equal(len(Db(url(p)).keys("O", "1")), 0)
    assert_equal(Bool(Db(url(p)).step_output("wf", 0)), False)

def test_many() raises:
    from std.collections import Dict
    var p = "/tmp/dbos_mojo_many.db"
    reset(p)
    var s = Db(url(p))
    var obj = DurableObject("Cart", "u1")
    var v = Dict[String, String]()
    v["a"] = "1"; v["b"] = "2"
    obj.set_many(s, v)
    var ks = List[String]()
    ks.append("a"); ks.append("b"); ks.append("zz")
    var got = obj.get_many(Db(url(p)), ks)
    assert_equal(len(got), 2)
    assert_equal(got["b"], "2")
    obj.clear_all(s)
    assert_equal(len(obj.keys(s)), 0)

def main() raises:
    test_many()
    test_resume()
    test_uncommitted_tx_lost_on_crash()
    print("ok")
