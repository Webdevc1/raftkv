"""Command line client.

  python -m raftkv.cli put city Delhi
  python -m raftkv.cli get city
  python -m raftkv.cli cas city Delhi Mumbai
  python -m raftkv.cli delete city
  python -m raftkv.cli status
"""
import argparse
import asyncio
import json

from .client import RaftClient
from .server import parse_cluster
from .transport import TcpTransport

DEFAULT = "n1=127.0.0.1:7001,n2=127.0.0.1:7002,n3=127.0.0.1:7003"


async def run(args):
    cluster = parse_cluster(args.cluster)
    transport = TcpTransport(cluster)
    client = RaftClient(transport, list(cluster), timeout=5)
    try:
        if args.cmd == "put":
            print(await client.put(args.key, args.value))
        elif args.cmd == "get":
            print(await client.get(args.key))
        elif args.cmd == "delete":
            print(await client.delete(args.key))
        elif args.cmd == "cas":
            print(await client.cas(args.key, args.expected, args.value))
        elif args.cmd == "status":
            for node in cluster:
                print(json.dumps(await client.status(node) or {"id": node, "role": "unreachable"}))
    finally:
        await transport.close()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--cluster", default=DEFAULT)
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("put"); p.add_argument("key"); p.add_argument("value")
    p = sub.add_parser("get"); p.add_argument("key")
    p = sub.add_parser("delete"); p.add_argument("key")
    p = sub.add_parser("cas"); p.add_argument("key"); p.add_argument("expected"); p.add_argument("value")
    sub.add_parser("status")
    asyncio.run(run(ap.parse_args()))


if __name__ == "__main__":
    main()
