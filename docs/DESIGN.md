# RaftKV design notes

## The code, in one paragraph each

- **`node.py`:** the Raft algorithm. All state changes happen with no `await` in the middle, so
  asyncio never interleaves two handlers halfway through an update. Awaits happen only around
  network calls, and afterwards the code re-checks that it's still in the same role and term.
- **`storage.py`:** term, vote, log and snapshot. Everything is written and fsynced before the
  node replies, because a node that forgets its vote could vote twice and elect two leaders.
- **`state_machine.py`:** the key-value store, plus client sessions for exactly-once writes.
- **`transport.py`:** TCP with request IDs, plus an in-memory network that can partition, drop
  and delay messages, used by the tests.
- **`linearizability.py`:** a Wing & Gong checker. The chaos test is only as good as this, so
  it has its own tests.

## Decisions and alternatives

| Decision | Why | Alternative rejected |
| --- | --- | --- |
| Randomized election timeout, 150-300 ms | Split votes are rare and resolve in one more round | A fixed timeout: candidates collide repeatedly |
| New leader appends a no-op entry | A leader may only count replicas for entries from its own term (§5.4.2). The no-op makes earlier entries committable at once | Waiting for the next client write |
| Fast backtracking with conflict term and index | One round trip per conflicting term | Decrementing next_index one entry at a time |
| ReadIndex for reads | Linearizable without a log entry or disk write, so reads run about 20x faster here | Reads through the log (slow); lease-based reads (depend on clock assumptions) |
| Client sessions (client_id, seq) | Retries after a lost reply are applied exactly once | At-least-once: a retried "add" could apply twice |
| Snapshots, kept atomically with the log tail | Bounded disk and fast restart; laggards get the snapshot | An unbounded log |
| Fail waiting clients when a leader steps down | Their entries may be overwritten; the client retries safely with the same seq | Leaving them waiting until timeout |
| Request IDs and dropping a connection on any interrupted call | A cancelled request can leave an unread reply on the connection. That bug once caused endless elections | Trusting reply order on a pooled connection |
| A replication task never dies on an error | A silently dead task stops heartbeats and triggers needless elections | Letting the exception kill the task |

## A bug worth telling an interviewer about

Over real TCP, the cluster sometimes churned through dozens of elections. The cause: after
winning an election, a candidate cancelled its outstanding vote requests. A cancelled request
had already been sent on a pooled connection, so its reply was still on the way. The next
heartbeat on that connection read the old vote reply as its own answer, hit a missing field,
and the exception silently killed that follower's replication task. With no heartbeats, the
follower started an election, and the cycle repeated.

The in-memory test network couldn't misalign replies, so every test still passed. The fix had
three parts: drop the connection on any interrupted call, tag requests with IDs, and make
replication tasks survive errors. `test_no_needless_elections_over_tcp` now guards it.
