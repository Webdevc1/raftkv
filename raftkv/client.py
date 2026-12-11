"""Client library: finds the leader, follows redirects, retries safely.

Writes carry (client_id, seq). A retry reuses the same seq, so a write whose reply was
lost is never applied twice. One client sends one request at a time.
"""
import asyncio
import time
import uuid


class ClusterUnavailable(Exception):
    pass


class RaftClient:
    def __init__(self, transport, nodes, timeout: float = 10.0):
        self.transport, self.nodes, self.timeout = transport, list(nodes), timeout
        self.leader = None
        self.client_id = uuid.uuid4().hex
        self.seq = 0

    async def _call(self, msg):
        deadline, i = time.monotonic() + self.timeout, 0
        while time.monotonic() < deadline:
            target = self.leader or self.nodes[i % len(self.nodes)]
            i += 1
            reply = await self.transport.call(target, msg, 1.0)
            if reply is None:
                self.leader = None
                await asyncio.sleep(0.05)
                continue
            if reply.get("error") == "not_leader":
                hint = reply.get("leader")
                self.leader = hint if hint in self.nodes and hint != target else None
                if self.leader is None:
                    await asyncio.sleep(0.05)
                continue
            if reply.get("error") == "timeout":
                await asyncio.sleep(0.05)
                continue
            self.leader = target
            return reply
        raise ClusterUnavailable(f"no answer from the cluster within {self.timeout}s")

    async def _write(self, **fields):
        self.seq += 1
        return await self._call({"type": "client", "client_id": self.client_id, "seq": self.seq, **fields})

    async def put(self, key, value):
        return await self._write(op="put", key=key, value=value)

    async def delete(self, key):
        return (await self._write(op="delete", key=key)).get("deleted")

    async def cas(self, key, expected, value):
        return (await self._write(op="cas", key=key, expected=expected, value=value)).get("swapped")

    async def get(self, key):
        return (await self._call({"type": "client", "op": "get", "key": key}))["value"]

    async def status(self, node):
        return await self.transport.call(node, {"type": "client", "op": "status"}, 1.0)
