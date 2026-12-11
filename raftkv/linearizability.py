"""Checks that a history of concurrent operations is LINEARIZABLE: there is a single order
of the operations, consistent with real time, in which every result makes sense for one
sequential key-value store. That's the strongest consistency guarantee, and what Raft promises.

Algorithm: Wing & Gong's search with memoization, per key (keys are independent).
An operation whose outcome is unknown (the client timed out) may have taken effect at any
time after it started, or never.
"""
from dataclasses import dataclass, field
from functools import lru_cache

INF = float("inf")


@dataclass
class Op:
    key: str
    kind: str                 # put | get | delete | cas
    start: float
    end: float = INF          # INF = outcome unknown
    value: object = None      # put value / cas new value
    expected: object = None   # cas expected value
    result: object = None     # get value / cas swapped flag / delete existed flag
    known: bool = True
    id: int = field(default=0)


def _step(op, state):
    """Apply op to the register value `state`. Returns (new_state, result_ok)."""
    if op.kind == "put":
        return op.value, True
    if op.kind == "get":
        return state, (not op.known) or op.result == state
    if op.kind == "delete":
        return None, (not op.known) or op.result == (state is not None)
    if op.kind == "cas":
        swapped = state == op.expected
        return (op.value if swapped else state), (not op.known) or op.result == swapped
    raise ValueError(op.kind)


def check_key(ops) -> bool:
    ops = sorted(ops, key=lambda o: o.start)
    for i, o in enumerate(ops):
        o.id = i
    n = len(ops)

    @lru_cache(maxsize=None)
    def search(remaining: frozenset, state) -> bool:
        if not remaining:
            return True
        rem = [ops[i] for i in remaining]
        earliest_end = min(o.end for o in rem)
        for o in rem:
            if o.start > earliest_end:
                continue                      # some other op finished before this one began
            nxt = remaining - {o.id}
            if not o.known and o.kind != "get" and search(nxt, state):
                return True                   # an unknown write that never happened
            new_state, ok = _step(o, state)
            if ok and search(nxt, new_state):
                return True
        return False

    return search(frozenset(range(n)), None)


def check(history) -> dict:
    """history: list of Op. Returns {key: True/False}."""
    by_key = {}
    for op in history:
        if op.kind == "get" and not op.known:
            continue                          # a read with unknown result changes nothing
        by_key.setdefault(op.key, []).append(op)
    return {k: check_key(v) for k, v in by_key.items()}
