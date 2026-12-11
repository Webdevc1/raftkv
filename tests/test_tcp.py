"""The same cluster over real TCP sockets on localhost."""
import asyncio
import socket

from raftkv.client import RaftClient
from raftkv.node import RaftConfig, RaftNode
from raftkv.server import make_handler
from raftkv.state_machine import KVStateMachine
from raftkv.storage import FileStorage
from raftkv.transport import TcpTransport, close_server, serve

from conftest import run


def free_ports(n):
    socks = [socket.socket() for _ in range(n)]
    for s in socks:
        s.bind(("127.0.0.1", 0))
    ports = [s.getsockname()[1] for s in socks]
    for s in socks:
        s.close()
    return ports


def test_cluster_over_tcp(tmp_path):
    async def main():
        ids = ["n1", "n2", "n3"]
        addrs = {nid: ("127.0.0.1", p) for nid, p in zip(ids, free_ports(3))}
        cfg = RaftConfig(election_timeout=(0.15, 0.3), heartbeat_interval=0.05, rpc_timeout=0.1)
        nodes, servers, transports = {}, {}, []
        for nid in ids:
            t = TcpTransport({k: v for k, v in addrs.items() if k != nid})
            transports.append(t)
            nodes[nid] = RaftNode(nid, ids, FileStorage(tmp_path / nid, fsync=False), t, KVStateMachine(), cfg)
            servers[nid] = await serve(*addrs[nid], make_handler(nodes[nid]))
            await nodes[nid].start()
        ct = TcpTransport(addrs)
        client = RaftClient(ct, ids, timeout=5)
        await client.put("lang", "Python")
        assert await client.get("lang") == "Python"
        assert await client.cas("lang", "Python", "Go") is True

        leader = next(n for n in nodes.values() if n.role == "leader")
        close_server(servers[leader.id])
        await leader.stop()                            # kill the leader
        assert await client.get("lang") == "Go"        # a new leader answers
        await client.put("after", "failover")
        assert await client.get("after") == "failover"

        for n in nodes.values():
            await n.stop()
        for s in servers.values():
            close_server(s)
        for t in transports + [ct]:
            await t.close()
    run(main())


def test_no_needless_elections_over_tcp(tmp_path):
    """Regression: cancelled vote requests once left stale replies on pooled connections, which
    crashed replication and caused endless elections. A healthy cluster must keep one term."""
    async def main():
        ids = ["n1", "n2", "n3"]
        addrs = {nid: ("127.0.0.1", p) for nid, p in zip(ids, free_ports(3))}
        nodes, servers, transports = {}, {}, []
        for nid in ids:
            t = TcpTransport({k: v for k, v in addrs.items() if k != nid})
            transports.append(t)
            nodes[nid] = RaftNode(nid, ids, FileStorage(tmp_path / nid, fsync=False), t, KVStateMachine(), RaftConfig())
            servers[nid] = await serve(*addrs[nid], make_handler(nodes[nid]))
            await nodes[nid].start()
        ct = TcpTransport(addrs)
        client = RaftClient(ct, ids, timeout=5)
        await client.put("warm", "up")
        term = max(n.term for n in nodes.values())
        for i in range(300):
            await client.put(f"k{i}", str(i))
        await asyncio.sleep(1.0)                       # idle: heartbeats only
        terms = {n.term for n in nodes.values()}
        for n in nodes.values():
            await n.stop()
        for s in servers.values():
            close_server(s)
        for t in transports + [ct]:
            await t.close()
        assert terms == {term}, f"term moved from {term} to {terms}: needless elections"
    run(main())
