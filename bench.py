"""Measures RaftKV on real TCP on this machine: write and read throughput, latency, and how
long a leader failure interrupts service.

  python bench.py                  # 3- and 5-node clusters, fsync on
  python bench.py --quick
"""
import argparse
import asyncio
import platform
import socket
import statistics
import tempfile
import time
from pathlib import Path

from raftkv.client import RaftClient
from raftkv.node import RaftConfig, RaftNode
from raftkv.server import make_handler
from raftkv.state_machine import KVStateMachine
from raftkv.storage import FileStorage
from raftkv.transport import TcpTransport, close_server, serve


def free_ports(n):
    socks = [socket.socket() for _ in range(n)]
    for s in socks:
        s.bind(("127.0.0.1", 0))
    ports = [s.getsockname()[1] for s in socks]
    for s in socks:
        s.close()
    return ports


class LocalCluster:
    async def start(self, n, data_dir, fsync):
        self.ids = [f"n{i}" for i in range(1, n + 1)]
        self.addrs = {nid: ("127.0.0.1", p) for nid, p in zip(self.ids, free_ports(n))}
        self.nodes, self.servers, self.transports = {}, {}, []
        for nid in self.ids:
            t = TcpTransport({k: v for k, v in self.addrs.items() if k != nid})
            self.transports.append(t)
            node = RaftNode(nid, self.ids, FileStorage(Path(data_dir) / nid, fsync=fsync), t, KVStateMachine(),
                            RaftConfig(snapshot_threshold=5000))
            self.nodes[nid] = node
            self.servers[nid] = await serve(*self.addrs[nid], make_handler(node))
            await node.start()
        return self

    def client(self):
        t = TcpTransport(self.addrs)
        self.transports.append(t)
        return RaftClient(t, self.ids, timeout=10)

    async def kill(self, nid):
        close_server(self.servers.pop(nid))
        await self.nodes.pop(nid).stop()

    async def stop(self):
        for nid in list(self.nodes):
            await self.kill(nid)
        for t in self.transports:
            await t.close()


async def load(cluster, n_clients, seconds, kind):
    latencies, stop_at = [], time.monotonic() + seconds
    async def worker(i):
        client, j = cluster.client(), 0
        await client.put(f"warm{i}", "x")
        while time.monotonic() < stop_at:
            j += 1
            t0 = time.perf_counter()
            if kind == "write":
                await client.put(f"k{i}-{j % 100}", str(j))
            else:
                await client.get(f"warm{i}")
            latencies.append(time.perf_counter() - t0)
    t0 = time.perf_counter()
    await asyncio.gather(*(worker(i) for i in range(n_clients)))
    wall = time.perf_counter() - t0
    latencies.sort()
    return len(latencies) / wall, latencies[len(latencies) // 2] * 1000, latencies[int(len(latencies) * 0.99)] * 1000


async def failover(cluster):
    client = cluster.client()
    await client.put("before", "1")
    leader = next(n for n in cluster.nodes.values() if n.role == "leader")
    t0 = time.perf_counter()
    await cluster.kill(leader.id)
    await client.put("after", "1")                  # blocks until a new leader takes the write
    return (time.perf_counter() - t0) * 1000


async def main(args):
    rows = ["| Nodes | Operation | Clients | Ops/s | p50 latency (ms) | p99 latency (ms) |",
            "| --- | --- | --- | --- | --- | --- |"]
    fail_rows = ["| Nodes | Time from leader crash to next successful write (ms) |", "| --- | --- |"]
    secs = 2 if args.quick else 5
    for n in args.sizes:
        for kind in ("write", "read"):
            for clients in args.clients:
                with tempfile.TemporaryDirectory() as d:
                    c = await LocalCluster().start(n, d, fsync=not args.no_fsync)
                    await asyncio.sleep(1.0)
                    ops, p50, p99 = await load(c, clients, secs, kind)
                    await c.stop()
                rows.append(f"| {n} | {kind} | {clients} | {ops:.0f} | {p50:.1f} | {p99:.1f} |")
                print(rows[-1], flush=True)
        times = []
        for _ in range(2 if args.quick else 5):
            with tempfile.TemporaryDirectory() as d:
                c = await LocalCluster().start(n, d, fsync=not args.no_fsync)
                await asyncio.sleep(1.0)
                times.append(await failover(c))
                await c.stop()
        fail_rows.append(f"| {n} | median {statistics.median(times):.0f}, max {max(times):.0f} |")
        print(fail_rows[-1], flush=True)

    report = "\n".join(["# RaftKV benchmark", "",
                        f"All nodes on one machine over localhost TCP, fsync {'off' if args.no_fsync else 'on'}, "
                        f"{platform.system()} {platform.machine()}, Python {platform.python_version()}. "
                        "Election timeout 150-300 ms.", "", "## Throughput and latency", "", *rows, "",
                        "Reads use ReadIndex (no log entry), so they skip the disk write that every write needs.", "",
                        "## Failover", "", *fail_rows, ""])
    Path("benchmarks").mkdir(exist_ok=True)
    Path("benchmarks/results.md").write_text(report)
    print("\nSaved benchmarks/results.md")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--sizes", type=int, nargs="+", default=[3, 5])
    ap.add_argument("--clients", type=int, nargs="+", default=[1, 8, 32])
    ap.add_argument("--no-fsync", action="store_true")
    ap.add_argument("--quick", action="store_true")
    asyncio.run(main(ap.parse_args()))
