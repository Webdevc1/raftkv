# RaftKV benchmark

All nodes on one machine over localhost TCP, fsync on, Linux x86_64, Python 3.10.12. Election timeout 150-300 ms.

## Throughput and latency

| Nodes | Operation | Clients | Ops/s | p50 latency (ms) | p99 latency (ms) |
| --- | --- | --- | --- | --- | --- |
| 3 | write | 1 | 192 | 4.9 | 7.7 |
| 3 | write | 8 | 488 | 15.9 | 21.5 |
| 3 | write | 32 | 553 | 54.5 | 66.2 |
| 3 | read | 1 | 4475 | 0.2 | 0.5 |
| 3 | read | 8 | 4653 | 1.6 | 2.9 |
| 3 | read | 32 | 3255 | 7.6 | 21.3 |
| 5 | write | 1 | 113 | 8.4 | 12.2 |
| 5 | write | 8 | 394 | 19.3 | 27.5 |
| 5 | write | 32 | 506 | 59.8 | 70.9 |
| 5 | read | 1 | 2804 | 0.3 | 0.8 |
| 5 | read | 8 | 2668 | 2.7 | 5.3 |
| 5 | read | 32 | 2603 | 11.4 | 16.7 |

Reads use ReadIndex (no log entry), so they skip the disk write that every write needs.

## Failover

| Nodes | Time from leader crash to next successful write (ms) |
| --- | --- |
| 3 | median 314, max 315 |
| 5 | median 212, max 213 |
