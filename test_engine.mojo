from std.testing import assert_equal, assert_true, assert_false, assert_raises
from std.os import getenv
from db import Db
from value import P
from codec import IntC, StringC
from engine import Engine, Ctx, send, get_event, now_ms

def url() raises -> String:
    var u = getenv("DBOS_TEST_URL", "sqlite:/tmp/dbos_engine_test.db")
    return u

def fresh() raises -> Db:
    var d = Db(url())
    for t in ["object_state", "step_output", "workflow_status", "notifications", "workflow_events"]:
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

def main() raises:
    test_idempotent_start()
    test_crash_and_recover()
    test_typed_step()
    test_step_errors_retry_and_replay()
    test_queue_priority_concurrency_dedup()
    test_rate_limit()
    test_cancel_resume_fork()
    test_messaging_events_sleep()
    test_timeout_message()
    test_schedule()
    test_deadline()
    print("ok")
