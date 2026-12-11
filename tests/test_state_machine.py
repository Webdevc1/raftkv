from raftkv.state_machine import KVStateMachine


def test_put_get_delete_cas():
    sm = KVStateMachine()
    sm.apply({"op": "put", "key": "a", "value": "1"})
    assert sm.apply({"op": "get", "key": "a"})["value"] == "1"
    assert sm.apply({"op": "cas", "key": "a", "expected": "x", "value": "2"})["swapped"] is False
    assert sm.apply({"op": "cas", "key": "a", "expected": "1", "value": "2"})["swapped"] is True
    assert sm.apply({"op": "delete", "key": "a"})["deleted"] is True
    assert sm.get("a") is None


def test_retried_write_is_applied_once():
    sm = KVStateMachine()
    cmd = {"op": "cas", "key": "n", "expected": None, "value": "1", "client_id": "c", "seq": 1}
    first = sm.apply(cmd)
    sm.apply({"op": "put", "key": "n", "value": "9", "client_id": "other", "seq": 1})
    again = sm.apply(cmd)                          # the reply was lost, the client retried
    assert first == again == {"ok": True, "swapped": True} and sm.get("n") == "9"


def test_snapshot_round_trip():
    sm = KVStateMachine()
    sm.apply({"op": "put", "key": "a", "value": "1", "client_id": "c", "seq": 1})
    copy = KVStateMachine()
    copy.restore(sm.snapshot())
    assert copy.data == sm.data and copy.sessions == sm.sessions
