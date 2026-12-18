from std.testing import assert_equal, assert_true, assert_false, assert_raises
from std.os import getenv
from db import Db
from value import P
from codec import IntC, StringC
from value import sleep_ms
from archive import FileArchive, archive_completed, garbage_collect_archived, read_archived
from admin import delete_workflows, garbage_collect
from engine import Engine, Ctx, send, get_event, now_ms, read_stream

def url() raises -> String:
    var u = getenv("DBOS_TEST_URL", "sqlite:/tmp/dbos_engine_test.db")
    return u

def fresh() raises -> Db:
    var d = Db(url())
    for t in ["object_state", "step_output", "workflow_status", "notifications", "workflow_events", "workflow_streams", "debounces", "workflow_archive_log"]:
        _ = d.execute("DELETE FROM " + t, P())
    return d^

# side-effect counters live in the db so tests can see how often steps really ran
def bump(arg: String) raises -> String:
    var d = Db(url())
    _ = d.execute(
        "INSERT INTO object_state VALUES('runs','x',?,'1') ON CONFLICT(name,id,key) DO UPDATE"
        " SET value=CAST(CAST(object_state.value AS INTEGER)+1 AS TEXT)", P(arg))
    return "did-" + arg

def runs(d: Db, key: String) raises -> Int:
    var v = d.get("runs", "x", key)
    return Int(v.value()) if v else 0

def boom(arg: String) raises -> String:
    raise Error("boom " + arg)

def two_steps(mut ctx: Ctx, input: String) raises -> String:
    var a = ctx.step("a", bump, "a")
    var b = ctx.step("b", bump, "b")
    return a + "+" + b + ":" + input

def crashy(mut ctx: Ctx, input: String) raises -> String:
    _ = ctx.step("a", bump, "a")
    if input == "crash":
        raise Error("process died")
    return ctx.step("b", bump, "b")

def retrying(mut ctx: Ctx, input: String) raises -> String:
    return ctx.step("flaky", boom, "x", max_attempts=3, backoff_ms=1)

def catcher(mut ctx: Ctx, input: String) raises -> String:
    try:
        _ = ctx.step("flaky", boom, "x")
    except e:
        return "caught:" + String(e)
    return "no"

def waiter(mut ctx: Ctx, input: String) raises -> String:
    var m = ctx.recv("greet", 2000)
    ctx.set_event("seen", "yes")
    return m.value() if m else "timeout"

def sleeper(mut ctx: Ctx, input: String) raises -> String:
    ctx.sleep(30)
    return "woke"

def waiter2(mut ctx: Ctx, input: String) raises -> String:
    var m = ctx.recv("nothing", 30)
    return m.value() if m else "timeout"

def sleep_then_step(mut ctx: Ctx, input: String) raises -> String:
    ctx.sleep(30)
    return ctx.step("a", bump, "dl")

def echo(mut ctx: Ctx, input: String) raises -> String:
    _ = ctx.step("a", bump, "q")
    return input

def triple(n: Int) raises -> Int:
    _ = bump("typed")
    return n * 3

def typed_wf(mut ctx: Ctx, input: String) raises -> String:
    var v = ctx.step_as[IntC, IntC]("triple", triple, 14)
    if input == "crash":
        raise Error("process died")
    return String(v + 1)

def kid(mut ctx: Ctx, input: String) raises -> String:
    _ = bump("kid-" + input)
    if input == "bad":
        raise Error("kid failed")
    return "k:" + input

def parent(mut ctx: Ctx, input: String) raises -> String:
    var a = ctx.start_child("kid", "one")
    if input == "crash":
        raise Error("process died")
    var b = ctx.start_child("kid", "two", child_id="fixed-kid")
    return a + "," + b

def parent_bad(mut ctx: Ctx, input: String) raises -> String:
    try:
        _ = ctx.start_child("kid", "bad")
    except e:
        return "caught:" + String(e)
    return "no"

def parent_q(mut ctx: Ctx, input: String) raises -> String:
    var id = ctx.enqueue_child("cq", "kid", "q")
    var r = ctx.get_result(id, 2000)
    return id + "=" + r.value()

def streamer(mut ctx: Ctx, input: String) raises -> String:
    ctx.write_stream("s", "a")
    ctx.write_stream("s", "b")
    if input == "crash":
        raise Error("process died")
    ctx.write_stream("s", "c")
    ctx.close_stream("s")
    return "done"

def patched(mut ctx: Ctx, input: String) raises -> String:
    var first = ctx.step("first", bump, "pfirst")
    var tag = String("old")
    if ctx.patch("v2"):
        tag = "new"
    _ = ctx.step("second", bump, "psecond")
    return first + tag

def whoami(mut ctx: Ctx, input: String) raises -> String:
    var inner = ctx.start_child("whoami2", "")
    return ctx.authenticated_user() + "/" + ctx.assumed_role() + "/" + String(len(ctx.authenticated_roles())) + "|" + inner

def whoami2(mut ctx: Ctx, input: String) raises -> String:
    return ctx.authenticated_user() + "/" + ctx.assumed_role()

def big(mut ctx: Ctx, input: String) raises -> String:
    var s = ctx.step("echo", bump, input)
    return s + s

def slow(arg: String) raises -> String:
    sleep_ms(80)
    return "z"

def slowwf(mut ctx: Ctx, input: String) raises -> String:
    _ = ctx.step("slow", slow, "")
    return ctx.step("after", bump, "after")

def mk(d: Db) -> Engine:
    var e = Engine(d)
    e.register("two", two_steps)
    e.register("crashy", crashy)
    e.register("retry", retrying)
    e.register("catch", catcher)
    e.register("waiter", waiter)
    e.register("sleeper", sleeper)
    e.register("echo", echo)
    e.register("waiter2", waiter2)
    e.register("sts", sleep_then_step)
    e.register("typed", typed_wf)
    e.register("kid", kid)
    e.register("slowwf", slowwf)
    e.register("big", big)
    e.register("patched", patched)
    e.register("streamer", streamer)
    e.register("parent", parent)
    e.register("parent_bad", parent_bad)
    e.register("parent_q", parent_q)
    e.register("whoami", whoami, ["admin", "ops"])
    e.register("whoami2", whoami2)
    return e^

def test_idempotent_start() raises:
    var d = fresh()
    var e = mk(d)
    assert_equal(e.start("two", "w1", "in"), "did-a+did-b:in")
    assert_equal(e.start("two", "w1", "other"), "did-a+did-b:in")
    assert_equal(runs(d, "a"), 1)
    assert_equal(e.status("w1").value(), "SUCCESS")

def test_crash_and_recover() raises:
    var d = fresh()
    var e = mk(d)
    with assert_raises():
        _ = e.start("crashy", "c1", "crash")
    # simulate the process dying before it could record ERROR: back to PENDING
    _ = d.execute("UPDATE workflow_status SET status='PENDING', input='ok' WHERE id='c1'", P())
    assert_equal(e.recover(), 1)
    assert_equal(e.status("c1").value(), "SUCCESS")
    assert_equal(runs(d, "a"), 1)  # step a not re-run
    assert_equal(runs(d, "b"), 1)

def test_typed_step() raises:
    var d = fresh()
    var e = mk(d)
    with assert_raises():
        _ = e.start("typed", "t1", "crash")
    _ = d.execute("UPDATE workflow_status SET status='PENDING', input='ok' WHERE id='t1'", P())
    assert_equal(e.recover(), 1)
    assert_equal(e.output("t1").value(), "43")
    assert_equal(runs(d, "typed"), 1)  # typed step replayed from its recorded result

def test_children() raises:
    var d = fresh()
    var e = mk(d)
    with assert_raises():
        _ = e.start("parent", "p1", "crash")
    _ = d.execute("UPDATE workflow_status SET status='PENDING', input='ok' WHERE id='p1'", P())
    assert_equal(e.recover(), 1)
    assert_equal(e.output("p1").value(), "k:one,k:two")
    assert_equal(runs(d, "kid-one"), 1)  # child not re-run on parent replay
    assert_equal(e.status("p1-c0").value(), "SUCCESS")
    assert_equal(e.status("fixed-kid").value(), "SUCCESS")
    assert_equal(e.start("parent_bad", "p2"), "caught:kid failed")
    # queued child: dispatched concurrently with the waiting parent, polled by get_result
    e.enqueue("cq", "kid", "pq1-c0", "q")
    assert_equal(e.dispatch("cq"), 1)
    assert_equal(e.start("parent_q", "pq1"), "pq1-c0=k:q")
    # cancelling a parent cancels its queued children
    e.enqueue("cq", "kid", "pq2-c0", "z")
    _ = d.execute("UPDATE workflow_status SET parent_id='pq2' WHERE id='pq2-c0'", P())
    _ = d.execute("INSERT INTO workflow_status(id,name,status) VALUES('pq2','parent_q','PENDING')", P())
    assert_true(e.cancel("pq2"))
    assert_equal(e.status("pq2-c0").value(), "CANCELLED")

def test_streams() raises:
    var d = fresh()
    var e = mk(d)
    with assert_raises():
        _ = e.start("streamer", "s1", "crash")
    var r1 = read_stream(d, "s1", "s")
    assert_equal(len(r1.values), 2)
    assert_false(r1.closed)
    _ = d.execute("UPDATE workflow_status SET status='PENDING', input='ok' WHERE id='s1'", P())
    assert_equal(e.recover(), 1)  # replay must not duplicate a and b
    var r2 = read_stream(d, "s1", "s", r1.next_offset)
    assert_equal(len(r2.values), 1)
    assert_equal(r2.values[0], "c")
    assert_true(r2.closed)
    var all = read_stream(d, "s1", "s")
    assert_equal(len(all.values), 3)
    assert_equal(len(read_stream(d, "s1", "s", all.next_offset).values), 0)

def test_patch_and_versions() raises:
    var d = fresh()
    var e = mk(d)
    # a brand-new execution takes the patched branch
    assert_equal(e.start("patched", "pt1"), "did-pfirstnew")
    # an execution that already passed this point on old code (step 1 recorded as 'second') keeps the old branch
    _ = d.execute("INSERT INTO workflow_status(id,name,status,input,executor_id) VALUES('pt2','patched','PENDING','','local')", P())
    _ = d.execute("INSERT INTO step_output(wf,step,name,output) VALUES('pt2',0,'first','did-pfirst')", P())
    _ = d.execute("INSERT INTO step_output(wf,step,name,output) VALUES('pt2',1,'second','did-psecond')", P())
    assert_equal(e.recover(), 1)
    assert_equal(e.output("pt2").value(), "did-pfirstold")
    # executor-version routing: v2 engine does not claim or recover v1 work
    var e1 = Engine(d, "x1", "v1")
    e1.register("kid", kid)
    var e2 = Engine(d, "x2", "v2")
    e2.register("kid", kid)
    e1.enqueue("vq", "kid", "vk1", "a")
    assert_equal(e2.dispatch("vq"), 0)
    assert_equal(e1.dispatch("vq"), 1)
    assert_equal(e1.status("vk1").value(), "SUCCESS")

def test_debounce() raises:
    var d = fresh()
    var e = mk(d)
    var id1 = e.debounce("kid", "k", 1000, "a")
    var id2 = e.debounce("kid", "k", 1000, "b")
    assert_equal(id1, id2)  # same pending debounce
    assert_equal(e.run_debounced(now_ms()), 0)  # still inside the quiet period
    assert_equal(e.run_debounced(now_ms() + 5000), 1)
    assert_equal(e.output(id1).value(), "k:b")  # latest input wins, ran once
    assert_equal(runs(d, "kid-b"), 1)
    assert_equal(runs(d, "kid-a"), 0)
    assert_equal(e.run_debounced(now_ms() + 9000), 0)
    # max delay caps repeated pushes
    var s = now_ms()
    var i3 = e.debounce("kid", "m", 10000, "x", max_delay_ms=50)
    _ = e.debounce("kid", "m", 10000, "y", max_delay_ms=50)
    assert_equal(e.run_debounced(s + 100), 1)
    assert_equal(e.output(i3).value(), "k:y")

def test_roles() raises:
    var d = fresh()
    var e = mk(d)
    with assert_raises():
        _ = e.start("whoami", "w0", user="eve", roles=["guest"])
    with assert_raises():
        _ = e.start("whoami", "w0b")
    var r: List[String] = ["ops", "dev"]
    assert_equal(e.start("whoami", "w1", user="ann", roles=r), "ann/ops/2|ann/ops")  # child inherits identity

def test_blobs() raises:
    var d = fresh()
    d.enable_blobs("/tmp/dbos_mojo_blobs", 20)
    var e = mk(d)
    var input = String("x") * 100
    var out = e.start("big", "b1", input)
    assert_equal(out, "did-" + input + "did-" + input)
    assert_equal(e.output("b1").value(), out)
    var raw = d.query("SELECT input, output FROM workflow_status WHERE id='b1'", P())
    assert_true(raw[0][0].text().startswith("\x01blob:"))  # database holds references, not payloads
    assert_true(raw[0][1].text().startswith("\x01blob:"))
    assert_equal(e.start("big", "b1", input), out)  # idempotent re-start resolves the reference
    # small values stay inline
    assert_equal(e.start("kid", "b2", "s"), "k:s")
    var small = d.query("SELECT output FROM workflow_status WHERE id='b2'", P())
    assert_equal(small[0][0].text(), "k:s")

def test_partitions_and_delay() raises:
    var d = fresh()
    var e = mk(d)
    for i in range(3):
        e.enqueue("pq", "kid", "pa" + String(i), "a", partition_key="A")
    e.enqueue("pq", "kid", "pb0", "b", partition_key="B")
    # one running at a time per partition: A runs 1 of 3, B runs its 1
    assert_equal(e.dispatch_partitions("pq", partition_concurrency=1), 2)
    assert_equal(e.status("pb0").value(), "SUCCESS")
    # PENDING-free now (they finished), so the next pass takes one more from A
    assert_equal(e.dispatch_partitions("pq", partition_concurrency=1), 1)
    # delayed workflows are not claimed until due
    e.enqueue("dq", "kid", "dly", "d", delay_ms=60000)
    assert_equal(e.dispatch("dq"), 0)
    _ = d.execute("UPDATE workflow_status SET delay_until=1 WHERE id='dly'", P())
    assert_equal(e.dispatch("dq"), 1)

def test_retention() raises:
    var d = fresh()
    var e = mk(d)
    _ = e.start("streamer", "g1")
    _ = e.start("streamer", "g2")
    _ = e.start("kid", "g3", "x")
    e.enqueue("gq", "kid", "g4", "y")  # active: must survive
    assert_equal(delete_workflows(d, ["g4"]), 0)
    assert_equal(delete_workflows(d, ["g1"]), 1)
    assert_equal(len(read_stream(d, "g1", "s").values), 0)  # streams and steps went with it
    assert_equal(d.query("SELECT COUNT(*) FROM step_output WHERE wf='g1'", P())[0][0].int(), 0)
    _ = d.execute("UPDATE workflow_status SET updated_at=5 WHERE id='g2'", P())
    assert_equal(garbage_collect(d, older_than_ms=1000), 1)
    assert_equal(garbage_collect(d, keep_latest=0), 0)
    assert_true(Bool(e.status("g3")))
    assert_true(Bool(e.status("g4")))

def test_archive() raises:
    var d = fresh()
    var e = mk(d)
    var a = FileArchive("/tmp/dbos_mojo_archive")
    _ = e.start("streamer", "ar1")
    _ = e.start("kid", "ar2", "x")
    e.enqueue("aq", "kid", "ar3", "y")  # active: never archived or deleted
    # nothing archived yet, so archive-aware retention deletes nothing
    assert_equal(garbage_collect_archived(d, a, keep_latest=0, older_than_ms=10**15), 0)
    assert_equal(archive_completed(d, a), 2)
    assert_equal(archive_completed(d, a), 0)  # idempotent
    var snap = read_archived(a, "ar1").value()
    assert_true('"status":"SUCCESS"' in snap)
    assert_true('"function_name"' in snap)
    # a workflow that changes after archiving is archived again before it can be deleted
    _ = d.execute("UPDATE workflow_status SET updated_at=updated_at+1 WHERE id='ar2'", P())
    assert_equal(garbage_collect_archived(d, a, older_than_ms=10**15), 1)  # only ar1 (current snapshot)
    assert_true(not Bool(e.status("ar1")))
    assert_true(Bool(e.status("ar2")))
    assert_equal(archive_completed(d, a), 1)
    assert_equal(garbage_collect_archived(d, a, older_than_ms=10**15), 1)
    assert_true(Bool(e.status("ar3")))
    assert_true(Bool(read_archived(a, "ar2")))  # still readable from the archive after deletion

def test_step_errors_retry_and_replay() raises:
    var d = fresh()
    var e = mk(d)
    with assert_raises():
        _ = e.start("retry", "r1")
    assert_equal(e.status("r1").value(), "ERROR")
    assert_equal(e.start("catch", "k1"), "caught:boom x")
    assert_equal(e.start("catch", "k1"), "caught:boom x")  # error replayed deterministically

def test_queue_priority_concurrency_dedup() raises:
    var d = fresh()
    var e = mk(d)
    e.enqueue("q", "echo", "low", "L", priority=5)
    e.enqueue("q", "echo", "hi", "H", priority=1)
    e.enqueue("q", "echo", "mid", "M", priority=3)
    e.enqueue("q", "echo", "dup2", "x", priority=9, dedup_id="a")
    with assert_raises():
        e.enqueue("q", "echo", "dup3", "x", priority=9, dedup_id="a")
    assert_equal(e.dispatch("q", global_concurrency=2), 2)
    assert_equal(e.status("hi").value(), "SUCCESS")
    assert_equal(e.status("mid").value(), "SUCCESS")
    assert_equal(e.status("low").value(), "ENQUEUED")
    assert_equal(e.dispatch("q"), 2)  # low + dup2
    assert_equal(e.output("low").value(), "L")
    assert_equal(e.dispatch("q"), 0)

def test_rate_limit() raises:
    var d = fresh()
    var e = mk(d)
    for i in range(4):
        e.enqueue("rl", "echo", "r" + String(i), "x")
    assert_equal(e.dispatch("rl", rate_limit=3, rate_period_ms=60000), 3)
    assert_equal(e.dispatch("rl", rate_limit=3, rate_period_ms=60000), 0)

def test_cancel_resume_fork() raises:
    var d = fresh()
    var e = mk(d)
    e.enqueue("q2", "two", "cw", "z")
    assert_true(e.cancel("cw"))
    assert_equal(e.status("cw").value(), "CANCELLED")
    assert_equal(e.resume("cw"), "did-a+did-b:z")
    # fork from step 1: step 0 reused (a not re-run), step 1 re-executed
    assert_equal(e.fork("cw", "cw2", 1), "did-a+did-b:z")
    assert_equal(runs(d, "a"), 1)
    assert_equal(runs(d, "b"), 2)
    assert_equal(len(e.list_workflows(name="two")), 2)

def test_messaging_events_sleep() raises:
    var d = fresh()
    var e = mk(d)
    send(d, "m1", "greet", "hello")
    assert_equal(e.start("waiter", "m1"), "hello")
    assert_equal(get_event(d, "m1", "seen").value(), "yes")
    assert_equal(e.start("waiter", "m1"), "hello")  # replay: no second consume needed
    var t0 = now_ms()
    assert_equal(e.start("sleeper", "s1"), "woke")
    assert_true(now_ms() - t0 >= 25)
    var t1 = now_ms()
    assert_equal(e.start("sleeper", "s1"), "woke")
    assert_true(now_ms() - t1 < 25)  # completed workflow: nothing sleeps again

def test_timeout_message() raises:
    var d = fresh()
    var e = mk(d)
    assert_equal(e.start("waiter2", "none1"), "timeout")
    assert_false(Bool(get_event(d, "nobody", "k")))

def test_schedule() raises:
    var d = fresh()
    var e = mk(d)
    var t0 = 1797465600
    assert_equal(e.run_schedule("s", "echo", "*/30 * * * *", t0 - 1, t0 + 7200 - 1), 4)
    assert_equal(e.run_schedule("s", "echo", "*/30 * * * *", t0 - 1, t0 + 7200 - 1), 0)
    assert_equal(e.output("sched-s-" + String(t0 + 1800)).value(), String(t0 + 1800))

def test_deadline() raises:
    var d = fresh()
    var e = mk(d)
    with assert_raises():
        _ = e.start("sts", "dl", timeout_ms=5)
    assert_equal(e.status("dl").value(), "CANCELLED")  # deadline passed during sleep: the next step stopped it
    assert_equal(runs(d, "dl"), 0)
    # a deadline that expires while a step is running stops the workflow right after that step
    with assert_raises():
        _ = e.start("slowwf", "dl2", timeout_ms=20)
    assert_equal(e.status("dl2").value(), "CANCELLED")
    assert_equal(runs(d, "after"), 0)

def main() raises:
    test_idempotent_start()
    test_crash_and_recover()
    test_typed_step()
    test_children()
    test_streams()
    test_patch_and_versions()
    test_debounce()
    test_roles()
    test_blobs()
    test_partitions_and_delay()
    test_retention()
    test_archive()
    test_step_errors_retry_and_replay()
    test_queue_priority_concurrency_dedup()
    test_rate_limit()
    test_cancel_resume_fork()
    test_messaging_events_sleep()
    test_timeout_message()
    test_schedule()
    test_deadline()
    print("ok")
