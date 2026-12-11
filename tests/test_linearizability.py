"""The checker itself must catch real violations, or the chaos test proves nothing."""
from raftkv.linearizability import INF, Op, check


def test_accepts_a_correct_history():
    h = [Op("x", "put", 0, 1, value="a"), Op("x", "get", 2, 3, result="a"),
         Op("x", "put", 4, 6, value="b"), Op("x", "get", 5, 7, result="a")]   # overlapping: either order is fine
    assert check(h) == {"x": True}


def test_rejects_a_stale_read():
    h = [Op("x", "put", 0, 1, value="a"), Op("x", "put", 2, 3, value="b"), Op("x", "get", 4, 5, result="a")]
    assert check(h) == {"x": False}


def test_rejects_a_lost_write():
    h = [Op("x", "put", 0, 1, value="a"), Op("x", "get", 2, 3, result=None)]
    assert check(h) == {"x": False}


def test_rejects_double_cas_success():
    h = [Op("x", "put", 0, 1, value="a"),
         Op("x", "cas", 2, 5, expected="a", value="b", result=True),
         Op("x", "cas", 3, 6, expected="a", value="c", result=True)]     # both can't have seen "a"
    assert check(h) == {"x": False}


def test_unknown_write_may_or_may_not_have_happened():
    took_effect = [Op("x", "put", 0, INF, value="a", known=False), Op("x", "get", 2, 3, result="a")]
    never = [Op("x", "put", 0, INF, value="a", known=False), Op("x", "get", 2, 3, result=None)]
    assert check(took_effect) == {"x": True} and check(never) == {"x": True}
