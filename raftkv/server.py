"""One RaftKV server process: a Raft node plus the client API, on one TCP port.

  python -m raftkv.server --id n1 --cluster n1=127.0.0.1:7001,n2=127.0.0.1:7002,n3=127.0.0.1:7003
"""
import argparse
import asyncio

from .node import NotLeader, RaftConfig, RaftNode
from .state_machine import KVStateMachine
from .storage import FileStorage
from .transport import TcpTransport, close_server, serve

WRITE_FIELDS = ("op", "key", "value", "expected", "client_id", "seq")


def make_handler(node: RaftNode):
    """Answers both Raft RPCs (from other nodes) and client requests on the same port."""
    async def handler(msg):
        if msg.get("type") != "client":
            return await node.handle(msg)
        op = msg.get("op")
        if op == "status":
            return {"ok": True, **node.status()}
        try:
            if op == "get":
                return {"ok": True, "value": await node.read(msg["key"])}     # linearizable read
            return await node.submit({k: msg[k] for k in WRITE_FIELDS if k in msg})
        except NotLeader as e:
            return {"ok": False, "error": "not_leader", "leader": e.leader_id}
        except asyncio.TimeoutError:
            return {"ok": False, "error": "timeout"}
    return handler


def parse_cluster(text):
    nodes = {}
    for part in text.split(","):
        node_id, addr = part.split("=")
        host, port = addr.rsplit(":", 1)
        nodes[node_id] = (host, int(port))
    return nodes


async def run(node_id, cluster, data_dir, fsync=True, snapshot_threshold=1000):
    transport = TcpTransport({k: v for k, v in cluster.items() if k != node_id})
    node = RaftNode(node_id, list(cluster), FileStorage(data_dir, fsync=fsync), transport, KVStateMachine(),
                    RaftConfig(snapshot_threshold=snapshot_threshold))
    host, port = cluster[node_id]
    server = await serve(host, port, make_handler(node))
    await node.start()
    print(f"[{node_id}] listening on {host}:{port}, data in {data_dir}", flush=True)
    last = None
    try:
        while True:
            await asyncio.sleep(0.2)
            now = (node.role, node.term)
            if now != last:
                print(f"[{node_id}] {node.role} in term {node.term}", flush=True)
                last = now
    finally:
        await node.stop()
        close_server(server)
        await transport.close()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--id", required=True)
    ap.add_argument("--cluster", required=True, help="n1=host:port,n2=host:port,...")
    ap.add_argument("--data", default=None)
    ap.add_argument("--no-fsync", action="store_true")
    args = ap.parse_args()
    try:
        asyncio.run(run(args.id, parse_cluster(args.cluster), args.data or f"data/{args.id}", fsync=not args.no_fsync))
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
