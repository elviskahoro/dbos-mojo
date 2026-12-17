from journal import Journal

def main() raises:
    var j = Journal("/tmp/t.journal")
    j.set("Counter", "a", "n", "1\n2\tx")
    j.set("Counter", "a", "m", "z")
    j.record_step("wf1", 0, "out")
    var j2 = Journal("/tmp/t.journal")
    print(j2.get("Counter", "a", "n").value())
    print(len(j2.keys("Counter", "a")), j2.step_output("wf1", 0).value())
