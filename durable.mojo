"""Durable workflows and durable objects on top of the journal.

Replay model (same as DBOS): a workflow re-runs from the top after a crash; each
step first asks the journal for a recorded output and returns it instead of
re-running side effects.
"""
from journal import Journal


struct Workflow(Movable):
    var id: String
    var next_step: Int

    def __init__(out self, id: String):
        self.id = id
        self.next_step = 0

    def begin_step(mut self, journal: Journal) -> Tuple[Int, Optional[String]]:
        """Reserve the next step id; returns the recorded output if the step already ran."""
        var n = self.next_step
        self.next_step += 1
        return (n, journal.step_output(self.id, n))

    def end_step(self, mut journal: Journal, step: Int, output: String) raises:
        journal.record_step(self.id, step, output)


struct DurableObject:
    """Key/value state for one (name, id) object, persisted in the journal.

    Inside a workflow, pass `wf` so each write is a checkpointed step: on replay the
    recorded result is returned and the write is not applied twice.
    """

    var name: String
    var id: String

    def __init__(out self, name: String, id: String):
        self.name = name
        self.id = id

    def get(self, journal: Journal, key: String, default: String = "") raises -> String:
        var v = journal.get(self.name, self.id, key)
        if v:
            return v.value()
        return default

    def keys(self, journal: Journal) raises -> List[String]:
        return journal.keys(self.name, self.id)

    def clear(self, mut journal: Journal, key: String) raises:
        journal.clear(self.name, self.id, key)

    def clear_all(self, mut journal: Journal) raises:
        journal.clear_all(self.name, self.id)

    def set(self, mut journal: Journal, key: String, value: String) raises:
        journal.set(self.name, self.id, key, value)

    def set_step(
        self, mut journal: Journal, mut wf: Workflow, key: String, value: String
    ) raises:
        """Checkpointed write: applied once even if the workflow replays."""
        var s = wf.begin_step(journal)
        if s[1]:
            return
        journal.set(self.name, self.id, key, value)
        wf.end_step(journal, s[0], "ok")

    def incr_step(
        self, mut journal: Journal, mut wf: Workflow, key: String, by: Int = 1
    ) raises -> Int:
        """Checkpointed counter increment; returns the value after the increment."""
        var s = wf.begin_step(journal)
        if s[1]:
            return Int(s[1].value())
        var cur = Int(self.get(journal, key, "0"))
        var nxt = cur + by
        journal.set(self.name, self.id, key, String(nxt))
        wf.end_step(journal, s[0], String(nxt))
        return nxt
