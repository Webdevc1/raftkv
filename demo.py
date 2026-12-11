"""A live demo for interviews and the demo video: three real server processes.

  python demo.py

1. starts 3 nodes, 2. writes data, 3. kills the leader, 4. shows a new leader is elected
and nothing was lost, 5. restarts the old leader and shows it catches up.
"""
import asyncio
import subprocess
import sys
import tempfile
import time

from raftkv.client import RaftClient
from raftkv.server import parse_cluster
from raftkv.transport import TcpTransport

CLUSTER = "n1=127.0.0.1:7101,n2=127.0.0.1:7102,n3=127.0.0.1:7103"


DATA = tempfile.mkdtemp(prefix="raftkv-demo-")


def start(nid):
    return subprocess.Popen([sys.executable, "-m", "raftkv.server", "--id", nid, "--cluster", CLUSTER,
                             "--data", f"{DATA}/{nid}"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


async def statuses(client, ids):
    return {nid: (await client.status(nid)) or {"role": "down"} for nid in ids}


async def main():
    cluster = parse_cluster(CLUSTER)
    ids = list(cluster)
    procs = {nid: start(nid) for nid in ids}
    transport = TcpTransport(cluster)
    client = RaftClient(transport, ids, timeout=15)
    try:
        print("1. Starting 3 nodes...")
        await client.put("hello", "world")
        st = await statuses(client, ids)
        leader = next(n for n, s in st.items() if s["role"] == "leader")
        print(f"   leader is {leader} (term {st[leader]['term']})")

        print("2. Writing 50 keys...")
        for i in range(50):
            await client.put(f"key{i}", f"value{i}")
        print("   done")

        st = await statuses(client, ids)
        leader = next(n for n, s in st.items() if s["role"] == "leader")
        print(f"3. Killing the leader ({leader}, term {st[leader]['term']})...")
        procs[leader].terminate()
        procs[leader].wait()
        t0 = time.perf_counter()
        await client.put("after-crash", "still works")
        print(f"   the cluster accepted a write again after {(time.perf_counter() - t0) * 1000:.0f} ms")
        st = await statuses(client, ids)
        new = next(n for n, s in st.items() if s["role"] == "leader")
        print(f"   new leader is {new} (term {st[new]['term']})")
        ok = all([await client.get(f"key{i}") == f"value{i}" for i in range(50)])
        print(f"   all 50 keys still readable: {ok}")

        print(f"4. Restarting {leader}...")
        procs[leader] = start(leader)
        for _ in range(100):
            await asyncio.sleep(0.1)
            st = await statuses(client, ids)
            if st[leader].get("last_applied") == st[new].get("last_applied"):
                break
        print(f"   {leader} is a {st[leader]['role']} again and has applied {st[leader]['last_applied']} entries, "
              f"same as the leader: {st[leader].get('last_applied') == st[new].get('last_applied')}")
    finally:
        await transport.close()
        for p in procs.values():
            p.terminate()


if __name__ == "__main__":
    asyncio.run(main())
