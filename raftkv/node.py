"""The Raft consensus algorithm (Ongaro & Ousterhout, 2014), one node.

Every node is a follower, a candidate or the leader.
  * Election: a follower that hears nothing from a leader for a random 150-300 ms becomes a
    candidate, increments its term and asks for votes. A majority makes it leader.
    Randomized timeouts make split votes rare.
  * Replication: clients send writes to the leader. The leader appends them to its log and
    sends them to followers (AppendEntries). Once a majority stores an entry, it is
    COMMITTED: it can never be lost, even if the leader dies the next moment.
  * Safety: a node only votes for a candidate whose log is at least as up to date as its
    own, so any new leader already has every committed entry.
  * Compaction: once the log grows past a threshold, the applied prefix is replaced by a
    snapshot; followers too far behind receive the snapshot (InstallSnapshot).

All state changes run without awaiting in the middle, so asyncio never interleaves two
handlers halfway through an update.
"""
import asyncio
import logging
import random
import time
from dataclasses import dataclass

log = logging.getLogger("raftkv")


@dataclass
class RaftConfig:
    election_timeout: tuple = (0.15, 0.30)    # seconds, randomized per node and per term
    heartbeat_interval: float = 0.05
    rpc_timeout: float = 0.1
    max_batch: int = 64                       # log entries per AppendEntries message
    snapshot_threshold: int | None = 1000     # compact after this many applied entries (None = never)


class NotLeader(Exception):
    def __init__(self, leader_id=None):
        super().__init__(f"not the leader (leader is {leader_id})")
        self.leader_id = leader_id


class RaftNode:
    def __init__(self, node_id, peers, storage, transport, state_machine, config: RaftConfig | None = None):
        self.id = node_id
        self.peers = [p for p in peers if p != node_id]
        self.storage, self.transport, self.sm = storage, transport, state_machine
        self.cfg = config or RaftConfig()
        self.role, self.leader_id = "follower", None
        self.commit_index = self.last_applied = storage.snapshot_index
        if storage.snapshot_data is not None:
            self.sm.restore(storage.snapshot_data)
        self.next_index, self.match_index = {}, {}
        self._waiters = {}                    # log index -> (term, future) for clients waiting on a write
        self._triggers = {}                   # peer -> Event: "there is something new to send"
        self._tasks, self._peer_tasks = [], []
        self._deadline = 0.0
        self.running = False
        self.elections_started = 0

    # ---------------- lifecycle ----------------
    @property
    def term(self) -> int:
        return self.storage.term

    def majority(self) -> int:
        return (len(self.peers) + 1) // 2 + 1

    async def start(self):
        self.running = True
        self._reset_deadline()
        self._tasks.append(asyncio.create_task(self._ticker()))

    async def stop(self):
        self.running = False
        self.role = "stopped"
        tasks = self._tasks + self._peer_tasks
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        self._tasks, self._peer_tasks = [], []
        self._fail_waiters()

    def status(self) -> dict:
        return {"id": self.id, "role": self.role, "term": self.term, "leader": self.leader_id,
                "commit_index": self.commit_index, "last_applied": self.last_applied,
                "last_index": self.storage.last_index(), "snapshot_index": self.storage.snapshot_index}

    # ---------------- timers and elections ----------------
    def _reset_deadline(self):
        self._deadline = time.monotonic() + random.uniform(*self.cfg.election_timeout)

    async def _ticker(self):
        while self.running:
            await asyncio.sleep(0.01)
            if self.role != "leader" and time.monotonic() >= self._deadline:
                await self._start_election()

    async def _start_election(self):
        self.role, self.leader_id = "candidate", None
        term = self.term + 1
        self.storage.save_state(term, self.id)          # vote for ourselves, on disk first
        self._reset_deadline()
        self.elections_started += 1
        votes = 1
        if votes >= self.majority():
            self._become_leader()
            return
        req = {"type": "request_vote", "term": term, "candidate_id": self.id,
               "last_log_index": self.storage.last_index(), "last_log_term": self.storage.last_term()}
        calls = [asyncio.create_task(self.transport.call(p, req, self.cfg.rpc_timeout)) for p in self.peers]
        try:
            for fut in asyncio.as_completed(calls):
                reply = await fut
                if reply is None:
                    continue
                if reply["term"] > self.term:
                    self._step_down(reply["term"])
                    return
                if self.role != "candidate" or self.term != term:
                    return                               # something changed while we waited
                if reply.get("vote_granted"):
                    votes += 1
                    if votes >= self.majority():
                        self._become_leader()
                        return
        finally:
            for c in calls:
                c.cancel()

    def _step_down(self, term):
        if term > self.term:
            self.storage.save_state(term, None)
        if self.role == "leader":
            for t in self._peer_tasks:
                t.cancel()
            self._peer_tasks = []
            self._fail_waiters()
        self.role = "follower"
        self._reset_deadline()

    def _become_leader(self):
        self.role, self.leader_id = "leader", self.id
        nxt = self.storage.last_index() + 1
        self.next_index = {p: nxt for p in self.peers}
        self.match_index = {p: 0 for p in self.peers}
        self._triggers = {p: asyncio.Event() for p in self.peers}
        self._append_local(None)        # no-op entry: lets entries from earlier terms commit (Raft §8)
        self._peer_tasks = [asyncio.create_task(self._replicate(p)) for p in self.peers]
        self._advance_commit()          # a one-node cluster commits on its own

    # ---------------- leader: replication ----------------
    def _append_local(self, cmd) -> int:
        index = self.storage.last_index() + 1
        self.storage.append([{"index": index, "term": self.term, "cmd": cmd}])
        for ev in self._triggers.values():
            ev.set()
        return index

    async def submit(self, cmd, timeout: float = 5.0):
        """Replicate a command; returns the state machine's result once it is committed and applied."""
        if self.role != "leader":
            raise NotLeader(self.leader_id)
        index = self._append_local(cmd)
        fut = asyncio.get_running_loop().create_future()
        self._waiters[index] = (self.term, fut)
        self._advance_commit()
        return await asyncio.wait_for(fut, timeout)

    async def _replicate(self, peer):
        """One task per follower, for as long as we're leader. Errors are logged, never fatal:
        a dead replication task would silence heartbeats and trigger needless elections."""
        while self.running and self.role == "leader":
            try:
                await self._replicate_once(peer)
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("[%s] replication to %s failed; retrying", self.id, peer)
                await asyncio.sleep(self.cfg.heartbeat_interval)

    async def _replicate_once(self, peer):
        trigger = self._triggers[peer]
        term, s = self.term, self.storage
        ni = self.next_index[peer]
        if ni <= s.snapshot_index:                        # the entries it needs are compacted away
            req = {"type": "install_snapshot", "term": term, "leader_id": self.id,
                   "last_included_index": s.snapshot_index, "last_included_term": s.snapshot_term,
                   "data": s.snapshot_data}
            reply = await self.transport.call(peer, req, max(self.cfg.rpc_timeout, 1.0))
            if await self._check_reply(reply, term):
                self.match_index[peer] = max(self.match_index[peer], req["last_included_index"])
                self.next_index[peer] = self.match_index[peer] + 1
            return

        prev = ni - 1
        req = {"type": "append_entries", "term": term, "leader_id": self.id, "prev_log_index": prev,
               "prev_log_term": s.term_at(prev), "entries": s.entries_from(ni, self.cfg.max_batch),
               "leader_commit": self.commit_index}
        reply = await self.transport.call(peer, req, self.cfg.rpc_timeout)
        if not await self._check_reply(reply, term):
            return
        if not reply["success"]:
            self.next_index[peer] = self._next_after_conflict(reply)
            return
        self.match_index[peer] = max(self.match_index[peer], reply["match_index"])
        self.next_index[peer] = self.match_index[peer] + 1
        self._advance_commit()
        if self.next_index[peer] <= self.storage.last_index():
            return                                        # more to send: go again right away
        try:                                              # wait for new entries or the heartbeat tick
            await asyncio.wait_for(trigger.wait(), self.cfg.heartbeat_interval)
        except asyncio.TimeoutError:
            pass
        trigger.clear()

    async def _check_reply(self, reply, term) -> bool:
        """True if the reply is usable. Handles lost replies and higher terms."""
        if reply is None:
            await asyncio.sleep(self.cfg.heartbeat_interval)   # peer down or slow: retry later
            return False
        if reply["term"] > self.term:
            self._step_down(reply["term"])
            return False
        return self.role == "leader" and self.term == term

    def _next_after_conflict(self, reply) -> int:
        """Fast log backtracking: skip a whole conflicting term per round trip, not one entry."""
        ct, ci = reply.get("conflict_term"), reply.get("conflict_index", 1)
        if ct is not None:
            for i in range(self.storage.last_index(), self.storage.snapshot_index, -1):
                t = self.storage.term_at(i)
                if t == ct:
                    return i + 1
                if t < ct:
                    break
        return max(1, ci)

    def _advance_commit(self):
        if self.role != "leader":
            return
        for n in range(self.storage.last_index(), self.commit_index, -1):
            if self.storage.term_at(n) != self.term:
                break                                     # only count entries from our own term (§5.4.2)
            if 1 + sum(1 for p in self.peers if self.match_index[p] >= n) >= self.majority():
                self.commit_index = n
                self._apply()
                break

    # ---------------- every node: applying ----------------
    def _apply(self):
        while self.last_applied < self.commit_index:
            self.last_applied += 1
            e = self.storage.entry(self.last_applied)
            result = self.sm.apply(e["cmd"])
            waiter = self._waiters.pop(self.last_applied, None)
            if waiter:
                term, fut = waiter
                if not fut.done():
                    if term == e["term"]:
                        fut.set_result(result)
                    else:                                 # our entry was replaced by another leader's
                        fut.set_exception(NotLeader(self.leader_id))
        t = self.cfg.snapshot_threshold
        if t and self.last_applied - self.storage.snapshot_index >= t:
            self.storage.install_snapshot(self.last_applied, self.storage.term_at(self.last_applied),
                                          self.sm.snapshot())

    def _fail_waiters(self):
        for _, fut in self._waiters.values():
            if not fut.done():
                fut.set_exception(NotLeader(None))        # the client retries; sessions prevent doubles
        self._waiters.clear()

    # ---------------- linearizable reads without a log entry (ReadIndex) ----------------
    async def read(self, key, timeout: float = 2.0):
        """Raft §6.4: remember the commit index, prove we are still leader with one round of
        heartbeats, wait until applied up to that index, then read locally."""
        if self.role != "leader":
            raise NotLeader(self.leader_id)
        term, deadline = self.term, time.monotonic() + timeout
        while self.storage.term_at(self.commit_index) != term:   # our no-op isn't committed yet
            if time.monotonic() > deadline or self.role != "leader" or self.term != term:
                raise NotLeader(self.leader_id)
            await asyncio.sleep(0.005)
        read_index = self.commit_index
        if not await self._confirm_leadership(term):
            raise NotLeader(self.leader_id)
        while self.last_applied < read_index:
            await asyncio.sleep(0.001)
        return self.sm.get(key)

    async def _confirm_leadership(self, term) -> bool:
        if self.majority() == 1:
            return self.role == "leader" and self.term == term
        acks, s = 1, self.storage
        calls = []
        for p in self.peers:
            prev = min(self.next_index[p] - 1, s.last_index())
            req = {"type": "append_entries", "term": term, "leader_id": self.id, "prev_log_index": prev,
                   "prev_log_term": s.term_at(prev), "entries": [], "leader_commit": self.commit_index}
            calls.append(asyncio.create_task(self.transport.call(p, req, self.cfg.rpc_timeout)))
        try:
            for fut in asyncio.as_completed(calls):
                reply = await fut
                if reply is None:
                    continue
                if reply["term"] > self.term:
                    self._step_down(reply["term"])
                    return False
                if reply["term"] == term:
                    acks += 1                             # it accepts us as leader for this term
                    if acks >= self.majority():
                        return self.role == "leader" and self.term == term
            return False
        finally:
            for c in calls:
                c.cancel()

    # ---------------- RPC handlers ----------------
    def handle_request_vote(self, m) -> dict:
        if m["term"] > self.term:
            self._step_down(m["term"])
        granted = False
        if m["term"] == self.term and self.storage.voted_for in (None, m["candidate_id"]):
            mine = (self.storage.last_term(), self.storage.last_index())
            if (m["last_log_term"], m["last_log_index"]) >= mine:     # candidate's log is up to date
                granted = True
                if self.storage.voted_for != m["candidate_id"]:
                    self.storage.save_state(self.term, m["candidate_id"])
                self._reset_deadline()
        return {"term": self.term, "vote_granted": granted}

    def handle_append_entries(self, m) -> dict:
        if m["term"] < self.term:
            return {"term": self.term, "success": False}
        if m["term"] > self.term or self.role != "follower":
            self._step_down(m["term"])
        self.leader_id = m["leader_id"]
        self._reset_deadline()
        s, prev = self.storage, m["prev_log_index"]
        if prev > s.last_index():
            return {"term": self.term, "success": False, "conflict_index": s.last_index() + 1, "conflict_term": None}
        if prev >= s.snapshot_index and s.term_at(prev) != m["prev_log_term"]:
            ct, ci = s.term_at(prev), prev
            while ci - 1 > s.snapshot_index and s.term_at(ci - 1) == ct:
                ci -= 1
            return {"term": self.term, "success": False, "conflict_index": ci, "conflict_term": ct}

        entries = [e for e in m["entries"] if e["index"] > s.snapshot_index]
        for k, e in enumerate(entries):
            if e["index"] > s.last_index():
                s.append(entries[k:])
                break
            if s.term_at(e["index"]) != e["term"]:
                s.truncate_from(e["index"])               # drop our conflicting, uncommitted tail
                s.append(entries[k:])
                break
        last_new = prev + len(m["entries"])
        if m["leader_commit"] > self.commit_index:
            self.commit_index = max(self.commit_index, min(m["leader_commit"], last_new))
            self._apply()
        return {"term": self.term, "success": True, "match_index": last_new}

    def handle_install_snapshot(self, m) -> dict:
        if m["term"] < self.term:
            return {"term": self.term, "success": False}
        if m["term"] > self.term or self.role != "follower":
            self._step_down(m["term"])
        self.leader_id = m["leader_id"]
        self._reset_deadline()
        idx = m["last_included_index"]
        if idx > self.storage.snapshot_index:
            self.storage.install_snapshot(idx, m["last_included_term"], m["data"])
            if idx > self.last_applied:
                self.sm.restore(m["data"])
                self.last_applied = idx
            self.commit_index = max(self.commit_index, idx)
            self._apply()
        return {"term": self.term, "success": True}

    async def handle(self, m) -> dict:
        t = m.get("type")
        if t == "request_vote":
            return self.handle_request_vote(m)
        if t == "append_entries":
            return self.handle_append_entries(m)
        if t == "install_snapshot":
            return self.handle_install_snapshot(m)
        raise ValueError(f"unknown RPC {t!r}")
