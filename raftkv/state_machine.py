"""The replicated state machine: a key-value store.

Every node applies the same commands in the same order, so every node ends up with the
same data. Client sessions make retries safe: a client tags each write with
(client_id, seq). If a retry of an already-applied write arrives (the reply was lost),
the store returns the saved result instead of applying it twice: exactly-once semantics.
"""


class KVStateMachine:
    def __init__(self):
        self.data = {}
        self.sessions = {}            # client_id -> [last seq applied, its result]

    def apply(self, cmd):
        if cmd is None:               # a new leader's no-op entry
            return None
        cid, seq = cmd.get("client_id"), cmd.get("seq")
        if cid is not None and cid in self.sessions:
            last_seq, last_result = self.sessions[cid]
            if seq == last_seq:
                return last_result    # duplicate of the latest request: answer again, don't re-apply
            if seq < last_seq:
                return {"ok": False, "error": "stale request"}
        result = self._run(cmd)
        if cid is not None:
            self.sessions[cid] = [seq, result]
        return result

    def _run(self, cmd):
        op, key = cmd["op"], cmd.get("key")
        if op == "put":
            self.data[key] = cmd["value"]
            return {"ok": True}
        if op == "get":
            return {"ok": True, "value": self.data.get(key)}
        if op == "delete":
            existed = key in self.data
            self.data.pop(key, None)
            return {"ok": True, "deleted": existed}
        if op == "cas":                # compare-and-swap: set only if the current value is `expected`
            current = self.data.get(key)
            if current == cmd.get("expected"):
                if cmd["value"] is None:
                    self.data.pop(key, None)
                else:
                    self.data[key] = cmd["value"]
                return {"ok": True, "swapped": True}
            return {"ok": True, "swapped": False, "value": current}
        return {"ok": False, "error": f"unknown op {op!r}"}

    def get(self, key):
        return self.data.get(key)

    def snapshot(self):
        return {"data": dict(self.data), "sessions": {k: list(v) for k, v in self.sessions.items()}}

    def restore(self, snap):
        self.data = dict(snap["data"])
        self.sessions = {k: list(v) for k, v in snap["sessions"].items()}
