from raftkv.storage import FileStorage


def entries(start, n, term=1):
    return [{"index": i, "term": term, "cmd": {"op": "put", "key": f"k{i}", "value": i}} for i in range(start, start + n)]


def test_everything_survives_a_restart(tmp_path):
    s = FileStorage(tmp_path)
    s.save_state(3, "n2")
    s.append(entries(1, 5))
    s2 = FileStorage(tmp_path)
    assert (s2.term, s2.voted_for, s2.last_index(), s2.last_term()) == (3, "n2", 5, 1)


def test_truncate_removes_tail_on_disk(tmp_path):
    s = FileStorage(tmp_path)
    s.append(entries(1, 5))
    s.truncate_from(3)
    s.append(entries(3, 1, term=2))
    s2 = FileStorage(tmp_path)
    assert s2.last_index() == 3 and s2.term_at(3) == 2 and s2.term_at(2) == 1


def test_snapshot_keeps_the_tail(tmp_path):
    s = FileStorage(tmp_path)
    s.append(entries(1, 10))
    s.install_snapshot(6, 1, {"data": {"a": 1}, "sessions": {}})
    s2 = FileStorage(tmp_path)
    assert s2.snapshot_index == 6 and s2.last_index() == 10 and s2.entry(7)["index"] == 7
    assert s2.term_at(6) == 1 and s2.term_at(5) is None


def test_torn_last_line_is_ignored(tmp_path):
    s = FileStorage(tmp_path)
    s.append(entries(1, 3))
    with open(tmp_path / "log.jsonl", "a") as f:
        f.write('{"index": 4, "term"')            # crash in the middle of a write
    assert FileStorage(tmp_path).last_index() == 3
