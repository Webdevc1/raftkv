"""A test cluster: real Raft nodes and real disk storage, on an in-memory network we control."""
import asyncio
import time
import uuid

from raftkv.client import RaftClient
from raftkv.node import RaftConfig, RaftNode
from raftkv.server import make_handler
from raftkv.state_machine import KVStateMachine
from raftkv.storage import FileStorage
from raftkv.transport import Network

FAST = RaftConfig(election_timeout=(0.1, 0.2), heartbeat_interval=0.03, rpc_timeout=0.08, snapshot_threshold=None)


class Cluster:
    def __init__(self, n, tmp_path, config=FAST, network=None):
        self.ids = [f"n{i}" for i in range(1, n + 1)]
        self.dir, self.cfg = tmp_path, config
        self.net = network or Network()
        self.nodes = {}

    async def start(self):
        for nid in self.ids:
            await self.start_node(nid)
        return self

    async def start_node(self, nid):
        node = RaftNode(nid, self.ids, FileStorage(self.dir / nid, fsync=False), self.net.transport(nid),
                        KVStateMachine(), self.cfg)
        self.nodes[nid] = node
        self.net.register(nid, make_handler(node))
        await node.start()
        return node

    async def crash(self, nid):
        self.net.unregister(nid)
        node = self.nodes.pop(nid)
        await node.stop()

    async def stop(self):
        for nid in list(self.nodes):
            await self.crash(nid)

    async def wait_leader(self, among=None, timeout=5.0):
        among = set(among or self.nodes)
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            live = [n for n in self.nodes.values() if n.id in among]
            leaders = [n for n in live if n.role == "leader"]
            if leaders:
                best = max(leaders, key=lambda n: n.term)
                if all(n.term <= best.term for n in live) and best.storage.term_at(best.commit_index) == best.term:
                    return best
            await asyncio.sleep(0.02)
        raise AssertionError(f"no leader among {sorted(among)}")

    def client(self, timeout=5.0):
        return RaftClient(self.net.transport(f"client-{uuid.uuid4().hex[:6]}"), self.ids, timeout)

    async def wait_converged(self, timeout=5.0):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            nodes = list(self.nodes.values())
            target = max(n.commit_index for n in nodes)
            if all(n.last_applied == target for n in nodes) and len({repr(sorted(n.sm.data.items())) for n in nodes}) == 1:
                return nodes[0].sm.data
            await asyncio.sleep(0.02)
        raise AssertionError("nodes did not converge: " + str([n.status() for n in self.nodes.values()]))


def run(coro):
    return asyncio.run(coro)
