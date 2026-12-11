# RaftKV

A fault-tolerant, strongly consistent key-value database built on the **Raft** consensus
algorithm, from scratch in Python (standard library only). Run it on 3 or 5 servers: any
minority can crash or be cut off and the database keeps working, without ever losing a
committed write or returning stale data.

## Features

- **Leader election** with randomized timeouts. Votes and terms are persisted before replying, so no term ever has two leaders.
- **Log replication** with fast conflict backtracking (one round trip per conflicting term).
- **Durability:** term, vote and log are fsynced before every reply. Torn writes after a crash are detected on startup.
- **Snapshots:** the log is compacted once it grows past a threshold, and followers that fall too far behind catch up with `InstallSnapshot`.
- **Linearizable reads with ReadIndex:** reads skip the log and the disk, but still never return stale data.
- **Exactly-once writes:** client sessions deduplicate retried requests.
- **Operations:** `put`, `get`, `delete` and compare-and-swap.
- **Real networking:** length-prefixed JSON over TCP, with request IDs on every message.

## Quickstart (Windows, any Python 3.10+, no packages needed)

The fastest way to see it work is the live demo. It starts 3 server processes, writes data,
kills the leader, and shows a new leader taking over with nothing lost:

    python demo.py

To run a cluster by hand, open three terminals:

    python -m raftkv.server --id n1 --cluster n1=127.0.0.1:7001,n2=127.0.0.1:7002,n3=127.0.0.1:7003
    python -m raftkv.server --id n2 --cluster n1=127.0.0.1:7001,n2=127.0.0.1:7002,n3=127.0.0.1:7003
    python -m raftkv.server --id n3 --cluster n1=127.0.0.1:7001,n2=127.0.0.1:7002,n3=127.0.0.1:7003

and use it from a fourth:

    python -m raftkv.cli put city Delhi
    python -m raftkv.cli get city
    python -m raftkv.cli cas city Delhi Mumbai
    python -m raftkv.cli status

Close the leader's window and run `status` again to watch a new leader take over.

## How it's tested

    pip install pytest
    python -m pytest -v

| Test file | What it proves |
| --- | --- |
| `test_raft.py` | One leader per term; writes reach every node; re-election after a crash; a partitioned old leader can't commit and its uncommitted write is discarded; data survives restarting every node; lagging followers catch up from a snapshot; retries apply once |
| `test_chaos.py` | Five nodes, three clients, and a "nemesis" that randomly partitions the network, crashes and restarts nodes, and drops or delays 5% of messages. The recorded history is then **checked for linearizability**, and all nodes must end with identical data |
| `test_linearizability.py` | The checker catches stale reads, lost writes and double compare-and-swaps, so the chaos test can't pass vacuously |
| `test_storage.py`, `test_state_machine.py` | Crash-safe storage, snapshots, torn writes, deduplication |
| `test_tcp.py` | The same over real TCP, including failover, plus a regression test for a stale-reply bug that caused endless elections |

## Results

Measured with `python bench.py --quick`: all nodes on one machine over localhost TCP, fsync on,
Linux VM on a Windows laptop. Full table: [benchmarks/results.md](benchmarks/results.md).

| Cluster | Writes/s (1 client / 32 clients) | Reads/s (1 client) | Leader crash to next successful write |
| --- | --- | --- | --- |
| 3 nodes | 192 / 553 | 4,475 | about 0.3 s |
| 5 nodes | 113 / 506 | 2,804 | about 0.2 s |

Reads are about 20x faster than writes because ReadIndex skips the disk. Writes are limited by
one fsync per write per node. Batching several writes into one fsync ("group commit") is the
next optimization.

## Design

[docs/DESIGN.md](docs/DESIGN.md) explains each decision and the alternative it beat.

## Limits

- Cluster membership is fixed at start-up: no joint-consensus reconfiguration yet.
- One Python process per node: throughput is bounded by the interpreter and fsync, not the network.
- A client sends one request at a time (that's what makes session deduplication simple).
