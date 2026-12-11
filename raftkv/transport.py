"""How nodes talk.

  TcpTransport   real networking: length-prefixed JSON over TCP, one pooled connection per peer.
  Network        an in-memory network for tests that can drop, delay and partition messages,
                 and crash nodes, all reproducibly from a seed.

A call returns the reply dict, or None if the message or reply was lost or timed out.
Raft treats None exactly like a slow or dead node.
"""
import asyncio
import json
import random
from collections import defaultdict


# ---------------- TCP ----------------
async def write_frame(writer, obj):
    data = json.dumps(obj).encode()
    writer.write(len(data).to_bytes(4, "big") + data)
    await writer.drain()


async def read_frame(reader):
    n = int.from_bytes(await reader.readexactly(4), "big")
    return json.loads(await reader.readexactly(n))


async def serve(host, port, handler):
    """Starts a TCP server that answers each message with `await handler(message)`.
    Use close_server() to stop it AND drop open connections (what a crash looks like)."""
    connections = set()

    async def on_connection(reader, writer):
        connections.add(writer)
        try:
            while True:
                msg = await read_frame(reader)
                reply = await handler(msg)
                await write_frame(writer, {**reply, "rid": msg.get("rid")})   # echo the request id
        except (asyncio.IncompleteReadError, ConnectionError, OSError):
            pass
        finally:
            connections.discard(writer)
            writer.close()
    server = await asyncio.start_server(on_connection, host, port)
    server.raft_connections = connections
    return server


def close_server(server):
    server.close()
    for writer in list(server.raft_connections):
        writer.close()


class TcpTransport:
    def __init__(self, addresses: dict):
        self.addresses = addresses              # node id -> (host, port)
        self.conns = {}
        self.locks = defaultdict(asyncio.Lock)
        self._rid = 0

    async def call(self, target, msg, timeout):
        if target not in self.addresses:
            return None
        try:
            return await asyncio.wait_for(self._call(target, msg), timeout)
        except (OSError, asyncio.TimeoutError, asyncio.IncompleteReadError, ConnectionError, ValueError):
            return None

    async def _call(self, target, msg):
        async with self.locks[target]:
            try:
                conn = self.conns.get(target)
                if conn is None:
                    conn = await asyncio.open_connection(*self.addresses[target])
                    self.conns[target] = conn
                reader, writer = conn
                self._rid += 1
                rid = self._rid
                await write_frame(writer, {**msg, "rid": rid})
                reply = await read_frame(reader)
                if reply.get("rid") != rid:
                    raise ValueError("reply does not match request")
                return reply
            except BaseException:
                # Timed out, cancelled or failed halfway: an unread reply may still be on its way,
                # and the next request would read it as its own. Never reuse this connection.
                self._drop(target)
                raise

    def _drop(self, target):
        conn = self.conns.pop(target, None)
        if conn:
            conn[1].close()

    async def close(self):
        for target in list(self.conns):
            self._drop(target)


# ---------------- in-memory, for tests ----------------
class Network:
    def __init__(self, seed: int = 0, drop_rate: float = 0.0, max_delay: float = 0.0):
        self.rng = random.Random(seed)
        self.drop_rate, self.max_delay = drop_rate, max_delay
        self.handlers = {}                      # node id -> async handler
        self.blocked = set()                    # (a, b) pairs that can't talk

    def register(self, node_id, handler):
        self.handlers[node_id] = handler

    def unregister(self, node_id):
        self.handlers.pop(node_id, None)

    def transport(self, node_id):
        return MemTransport(self, node_id)

    def partition(self, *groups):
        """Nodes can only talk inside their own group. Unlisted senders (clients) reach everyone."""
        self.blocked = {(a, b) for g1 in groups for g2 in groups if g1 is not g2 for a in g1 for b in g2}

    def heal(self):
        self.blocked = set()

    def _lost(self, src, dst):
        return (src, dst) in self.blocked or self.rng.random() < self.drop_rate

    async def deliver(self, src, dst, msg, timeout):
        if self._lost(src, dst) or dst not in self.handlers:
            await asyncio.sleep(min(timeout, 0.02))
            return None
        delay = self.rng.random() * self.max_delay
        await asyncio.sleep(delay)
        handler = self.handlers.get(dst)
        if handler is None:
            return None
        try:
            reply = await asyncio.wait_for(handler(json.loads(json.dumps(msg))), max(timeout - delay, 0.001))
        except (asyncio.TimeoutError, Exception):
            return None
        if self._lost(dst, src) or dst not in self.handlers:
            return None
        return json.loads(json.dumps(reply))


class MemTransport:
    def __init__(self, network: Network, node_id):
        self.network, self.node_id = network, node_id

    async def call(self, target, msg, timeout):
        return await self.network.deliver(self.node_id, target, msg, timeout)

    async def close(self):
        pass
