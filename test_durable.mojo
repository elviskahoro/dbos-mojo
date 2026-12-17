from std.testing import assert_equal, assert_true
from journal import Journal
from turso_store import TursoStore
from durable import Workflow, DurableObject

def order_workflow(path: String, crash_after: Int) raises -> Int:
    """Increment a counter 3 times as steps; optionally 'crash' after N steps."""
    var j = Journal(path)
    var wf = Workflow("order-1")
    var obj = DurableObject("Counter", "c1")
    var last = 0
    for i in range(3):
        if i == crash_after:
            return -1  # simulated crash: process dies here
        last = obj.incr_step(j, wf, "n")
    obj.set_step(j, wf, "status", "done")
    return last

def test_resume_does_not_double_apply() raises:
    var p = "/tmp/dbos_mojo_test.journal"
    with open(p, "w") as f:
        f.write("")
    assert_equal(order_workflow(p, 2), -1)  # crashed after 2 steps
    assert_equal(order_workflow(p, 99), 3)  # replay: 2 recorded + 1 new
    assert_equal(order_workflow(p, 99), 3)  # full replay: no new effects
    var j = Journal(p)
    var obj = DurableObject("Counter", "c1")
    assert_equal(obj.get(j, "n"), "3")
    assert_equal(obj.get(j, "status"), "done")
    assert_equal(len(obj.keys(j)), 2)
    obj.clear(j, "status")
    assert_equal(len(Journal(p).keys("Counter", "c1")), 1)

def test_escaping_roundtrip() raises:
    var p = "/tmp/dbos_mojo_esc.journal"
    with open(p, "w") as f:
        f.write("")
    var j = Journal(p)
    DurableObject("O", "1").set(j, "k", "a\tb\nc\\d")
    assert_equal(DurableObject("O", "1").get(Journal(p), "k"), "a\tb\nc\\d")

def main() raises:
    test_resume_does_not_double_apply()
    test_escaping_roundtrip()
    print("ok")
