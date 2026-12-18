"""Durable workflows and durable objects on top of the journal.

Replay model (same as DBOS): a workflow re-runs from the top after a crash; each
step first asks the journal for a recorded output and returns it instead of
re-running side effects.
"""
from std.collections import Dict
from store import Store
from codec import Codec, Key


struct Workflow(Movable):
    var id: String
    var next_step: Int

    def __init__(out self, id: String):
        self.id = id
        self.next_step = 0

    def begin_step[S: Store](mut self, journal: S) raises -> Tuple[Int, Optional[String]]:
        """Reserve the next step id; returns the recorded output if the step already ran."""
        var n = self.next_step
        self.next_step += 1
        return (n, journal.step_output(self.id, n))

    def end_step[S: Store](self, mut journal: S, step: Int, output: String) raises:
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

    def get[S: Store](self, journal: S, key: String, default: String = "") raises -> String:
        var v = journal.get(self.name, self.id, key)
        if v:
            return v.value()
        return default

    def get_many[S: Store](
        self, journal: S, keys: List[String]
    ) raises -> Dict[String, String]:
        """Values for the keys that are set; unset keys are omitted."""
        var out = Dict[String, String]()
        for k in keys:
            var v = journal.get(self.name, self.id, k)
            if v:
                out[k] = v.value()
        return out^

    def set_many[S: Store](
        self, mut journal: S, values: Dict[String, String]
    ) raises:
        """All values commit in one transaction: readers see all of them or none."""
        journal.begin()
        try:
            for e in values.items():
                journal.set(self.name, self.id, e.key, e.value)
            journal.commit()
        except e:
            journal.rollback()
            raise Error(String(e))

    def get_as[C: Codec, S: Store](
        self, journal: S, key: String
    ) raises -> Optional[C.T]:
        """Typed read: None if the key is unset; raises if the stored text does not decode as C.T."""
        var v = journal.get(self.name, self.id, key)
        if not v:
            return None
        return C.decode(v.value())

    def set_as[C: Codec, S: Store](
        self, mut journal: S, key: String, value: C.T
    ) raises:
        journal.set(self.name, self.id, key, C.encode(value))

    def set_step_as[C: Codec, S: Store](
        self, mut journal: S, mut wf: Workflow, key: String, value: C.T
    ) raises:
        """Typed checkpointed write: applied once even if the workflow replays."""
        self.set_step(journal, wf, key, C.encode(value))

    def read[C: Codec, S: Store](self, journal: S, key: Key[C]) raises -> Optional[C.T]:
        """Typed read through a `Key`: the type comes from the key, not the call site."""
        return self.get_as[C](journal, key.name)

    def write[C: Codec, S: Store](self, mut journal: S, key: Key[C], value: C.T) raises:
        self.set_as[C](journal, key.name, value)

    def write_step[C: Codec, S: Store](
        self, mut journal: S, mut wf: Workflow, key: Key[C], value: C.T
    ) raises:
        """Typed checkpointed write through a `Key`."""
        self.set_step_as[C](journal, wf, key.name, value)

    def keys[S: Store](self, journal: S) raises -> List[String]:
        return journal.keys(self.name, self.id)

    def clear[S: Store](self, mut journal: S, key: String) raises:
        journal.clear(self.name, self.id, key)

    def clear_all[S: Store](self, mut journal: S) raises:
        journal.clear_all(self.name, self.id)

    def set[S: Store](self, mut journal: S, key: String, value: String) raises:
        journal.set(self.name, self.id, key, value)

    def set_step[S: Store](
        self, mut journal: S, mut wf: Workflow, key: String, value: String
    ) raises:
        """Checkpointed write: applied once even if the workflow replays."""
        var s = wf.begin_step(journal)
        if s[1]:
            return
        journal.begin()
        journal.set(self.name, self.id, key, value)
        wf.end_step(journal, s[0], "ok")
        journal.commit()

    def incr_step[S: Store](
        self, mut journal: S, mut wf: Workflow, key: String, by: Int = 1
    ) raises -> Int:
        """Checkpointed counter increment; returns the value after the increment."""
        var s = wf.begin_step(journal)
        if s[1]:
            return Int(s[1].value())
        var cur = Int(self.get(journal, key, "0"))
        var nxt = cur + by
        journal.begin()
        journal.set(self.name, self.id, key, String(nxt))
        wf.end_step(journal, s[0], String(nxt))
        journal.commit()
        return nxt
