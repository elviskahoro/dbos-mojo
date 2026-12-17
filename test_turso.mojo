from std.testing import assert_equal
from db import Db
from durable import Workflow, DurableObject

def run(path: String, crash_after: Int) raises -> Int:
    var s = Db("sqlite:" + path)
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
    assert_equal(run(p, 2), -1)
    assert_equal(run(p, 99), 3)
    assert_equal(run(p, 99), 3)
    var s = Db("sqlite:" + p)
    var obj = DurableObject("Counter", "c1")
    assert_equal(obj.get(s, "n"), "3")
    assert_equal(obj.get(s, "status"), "done")
    assert_equal(len(obj.keys(s)), 2)
    obj.clear(s, "status")
    assert_equal(len(Db("sqlite:" + p).keys("Counter", "c1")), 1)

def test_uncommitted_tx_lost_on_crash() raises:
    var p = "/tmp/dbos_mojo_turso_tx.db"
    var s = Db("sqlite:" + p)
    s.begin()
    s.set("O", "1", "k", "v")
    s.record_step("wf", 0, "x")
    # crash before commit: nothing may be visible after reopen
    assert_equal(len(Db("sqlite:" + p).keys("O", "1")), 0)
    assert_equal(Bool(Db("sqlite:" + p).step_output("wf", 0)), False)

def main() raises:
    test_resume()
    test_uncommitted_tx_lost_on_crash()
    print("ok")
