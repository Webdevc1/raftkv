import asyncio
import time

import pytest

from raftkv.node import NotLeader, RaftConfig
from raftkv.transport import Network

from conftest import FAST, Cluster, run


def test_exactly_one_leader_per_term(tmp_path):
    async def main():
        c = await Cluster(5, tmp_path).start()
        await c.wait_leader()
        seen = {}
        end = time.monotonic() + 1.0
        while time.monotonic() < end:
            for n in c.nodes.values():
                if n.role == "leader":
                    seen.setdefault(n.term, set()).add(n.id)
            await asyncio.sleep(0.01)
        await c.stop()
        assert all(len(ids) == 1 for ids in seen.values()), seen
    run(main())


def test_write_reaches_every_node(tmp_path):
    async def main():
        c = await Cluster(3, tmp_path).start()
        await c.wait_leader()
        client = c.client()
        await client.put("city", "Delhi")
        assert await client.get("city") == "Delhi"
        data = await c.wait_converged()
        await c.stop()
        assert data == {"city": "Delhi"}
    run(main())


def test_new_leader_after_leader_crash(tmp_path):
    async def main():
        c = await Cluster(3, tmp_path).start()
        old = await c.wait_leader()
        client = c.client()
        await client.put("a", "1")
        await c.crash(old.id)
        new = await c.wait_leader()
        assert new.id != old.id and new.term > old.term
        await client.put("b", "2")
        assert await client.get("a") == "1" and await client.get("b") == "2"
        await c.stop()
    run(main())


def test_minority_side_cannot_commit_and_is_overwritten(tmp_path):
    async def main():
        c = await Cluster(3, tmp_path).start()
        old = await c.wait_leader()
        others = [n for n in c.ids if n != old.id]
        c.net.partition([old.id], others)
        with pytest.raises((asyncio.TimeoutError, NotLeader)):
            await old.submit({"op": "put", "key": "lost", "value": "x"}, timeout=0.6)
        new = await c.wait_leader(among=others)
        await c.client().put("kept", "y")
        c.net.heal()
        data = await c.wait_converged()
        assert old.role == "follower" and new.role == "leader"
        assert data == {"kept": "y"}                 # the uncommitted write on the minority side is gone
        await c.stop()
    run(main())


def test_data_survives_restarting_every_node(tmp_path):
    async def main():
        c = await Cluster(3, tmp_path).start()
        await c.wait_leader()
        client = c.client()
        for i in range(20):
            await client.put(f"k{i}", str(i))
        await c.stop()
        for nid in c.ids:                              # brand-new processes, same disks
            await c.start_node(nid)
        await c.wait_leader()
        client = c.client()
        values = [await client.get(f"k{i}") for i in range(20)]
        await c.stop()
        assert values == [str(i) for i in range(20)]
    run(main())


def test_lagging_follower_catches_up_from_snapshot(tmp_path):
    async def main():
        cfg = RaftConfig(election_timeout=(0.1, 0.2), heartbeat_interval=0.03, rpc_timeout=0.08, snapshot_threshold=20)
        c = Cluster(3, tmp_path, config=cfg)
        await c.start()
        leader = await c.wait_leader()
        lagger = next(n for n in c.ids if n != leader.id)
        await c.crash(lagger)
        client = c.client()
        for i in range(100):
            await client.put(f"k{i}", str(i))
        assert leader.storage.snapshot_index > 0     # the leader compacted its log
        node = await c.start_node(lagger)
        data = await c.wait_converged()
        await c.stop()
        assert node.storage.snapshot_index > 0 and len(data) == 100
    run(main())


def test_leader_retries_are_exactly_once(tmp_path):
    async def main():
        c = await Cluster(3, tmp_path).start()
        leader = await c.wait_leader()
        cmd = {"op": "cas", "key": "n", "expected": None, "value": "1", "client_id": "c1", "seq": 1}
        first = await leader.submit(dict(cmd))
        await leader.submit({"op": "put", "key": "n", "value": "2", "client_id": "c2", "seq": 1})
        again = await leader.submit(dict(cmd))
        data = await c.wait_converged()
        await c.stop()
        assert first == again and data == {"n": "2"}
    run(main())


def test_one_node_cluster_works_alone(tmp_path):
    async def main():
        c = await Cluster(1, tmp_path).start()
        await c.wait_leader()
        client = c.client()
        await client.put("solo", "yes")
        assert await client.get("solo") == "yes"
        await c.stop()
    run(main())
