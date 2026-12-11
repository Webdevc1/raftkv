"""Clients hammer the cluster while a "nemesis" randomly cuts the network, crashes and
restarts nodes, drops and delays messages. Afterwards the recorded history must be
linearizable and every node must hold the same data."""
import asyncio
import random
import time

import pytest

from raftkv.client import ClusterUnavailable
from raftkv.linearizability import INF, Op, check
from raftkv.transport import Network

from conftest import Cluster, run


async def client_loop(client, name, rng, history, stop_at):
    i = 0
    while time.monotonic() < stop_at:
        i += 1
        key = rng.choice(["x", "y"])
        kind = rng.choice(["put", "put", "get", "get", "cas", "delete"])
        op = Op(key=key, kind=kind, start=time.monotonic())
        try:
            if kind == "put":
                op.value = f"{name}-{i}"
                await client.put(key, op.value)
            elif kind == "get":
                op.result = await client.get(key)
            elif kind == "cas":
                op.expected = rng.choice([None] + [e.value for e in history[-6:] if e.kind == "put"])
                op.value = f"{name}-{i}"
                op.result = await client.cas(key, op.expected, op.value)
            else:
                op.result = await client.delete(key)
            op.end = time.monotonic()
        except (ClusterUnavailable, asyncio.TimeoutError):
            op.known, op.end = False, INF
            client.seq += 0                            # the next request uses a new seq: fine, this one may or may not have happened
        history.append(op)
        await asyncio.sleep(rng.uniform(0.005, 0.03))


async def nemesis(c, rng, stop_at):
    down = []
    while time.monotonic() < stop_at:
        await asyncio.sleep(rng.uniform(0.2, 0.5))
        action = rng.choice(["partition", "heal", "crash", "restart"])
        if action == "partition":
            ids = c.ids[:]
            rng.shuffle(ids)
            cut = rng.randint(1, len(ids) - 1)
            c.net.partition(ids[:cut], ids[cut:])
        elif action == "heal":
            c.net.heal()
        elif action == "crash" and len(down) < (len(c.ids) - 1) // 2:
            victim = rng.choice(list(c.nodes))
            await c.crash(victim)
            down.append(victim)
        elif action == "restart" and down:
            await c.start_node(down.pop(0))
    c.net.heal()
    for nid in down:
        await c.start_node(nid)


@pytest.mark.parametrize("seed", [1, 2])
def test_linearizable_under_chaos(tmp_path, seed):
    async def main():
        rng = random.Random(seed)
        c = await Cluster(5, tmp_path, network=Network(seed=seed, drop_rate=0.05, max_delay=0.01)).start()
        await c.wait_leader()
        history = []
        stop_at = time.monotonic() + 4.0
        clients = [client_loop(c.client(timeout=1.5), f"c{i}", random.Random(seed * 10 + i), history, stop_at)
                   for i in range(3)]
        await asyncio.gather(nemesis(c, rng, stop_at), *clients)
        await c.wait_leader(timeout=10)
        await c.wait_converged(timeout=10)
        await c.stop()
        known = sum(op.known for op in history)
        assert known > 50, f"too few successful operations ({known}) to mean anything"
        results = check(history)
        assert all(results.values()), f"NOT linearizable: {results}"
    run(main())
