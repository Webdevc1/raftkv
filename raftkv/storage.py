"""Durable state: everything a Raft node must not forget across a crash.

  state.json     current term and who we voted for (rewritten atomically)
  log.jsonl      the log, one entry per line (appended, fsynced before we reply)
  snapshot.json  the state machine at some index, replacing all log entries up to it

Raft's safety depends on this: if a node forgets a vote, it could vote twice in one term
and two leaders could be elected. So every change is on disk before the node answers.
"""
import json
import os
from pathlib import Path


class FileStorage:
    def __init__(self, path, fsync: bool = True):
        self.dir = Path(path)
        self.dir.mkdir(parents=True, exist_ok=True)
        self.fsync = fsync
        self.term, self.voted_for = 0, None
        self.snapshot_index, self.snapshot_term, self.snapshot_data = 0, 0, None
        self.entries = []                       # entries[i] has index snapshot_index + 1 + i
        self._load()

    # ---------- files ----------
    def _write_atomic(self, name, obj):
        tmp = self.dir / (name + ".tmp")
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(obj, f)
            f.flush()
            if self.fsync:
                os.fsync(f.fileno())
        os.replace(tmp, self.dir / name)        # atomic: readers see the old file or the new one

    def _load(self):
        state = self.dir / "state.json"
        if state.exists():
            d = json.loads(state.read_text(encoding="utf-8"))
            self.term, self.voted_for = d["term"], d["voted_for"]
        snap = self.dir / "snapshot.json"
        if snap.exists():
            d = json.loads(snap.read_text(encoding="utf-8"))
            self.snapshot_index, self.snapshot_term, self.snapshot_data = d["index"], d["term"], d["data"]
        log = self.dir / "log.jsonl"
        if log.exists():
            with open(log, encoding="utf-8") as f:
                for line in f:
                    if not line.strip():
                        continue
                    try:
                        e = json.loads(line)
                    except json.JSONDecodeError:
                        break                   # a torn final write from a crash: never acknowledged
                    if e["index"] <= self.snapshot_index:
                        continue
                    if e["index"] != self.last_index() + 1:
                        break
                    self.entries.append(e)

    def _rewrite_log(self):
        tmp = self.dir / "log.jsonl.tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            for e in self.entries:
                f.write(json.dumps(e) + "\n")
            f.flush()
            if self.fsync:
                os.fsync(f.fileno())
        os.replace(tmp, self.dir / "log.jsonl")

    # ---------- term and vote ----------
    def save_state(self, term, voted_for):
        self.term, self.voted_for = term, voted_for
        self._write_atomic("state.json", {"term": term, "voted_for": voted_for})

    # ---------- log ----------
    def last_index(self) -> int:
        return self.snapshot_index + len(self.entries)

    def last_term(self) -> int:
        return self.entries[-1]["term"] if self.entries else self.snapshot_term

    def term_at(self, index):
        """Term of the entry at `index`, or None if we don't have it."""
        if index == self.snapshot_index:
            return self.snapshot_term
        if index < self.snapshot_index or index > self.last_index():
            return None
        return self.entries[index - self.snapshot_index - 1]["term"]

    def entry(self, index):
        return self.entries[index - self.snapshot_index - 1]

    def entries_from(self, index, limit):
        start = index - self.snapshot_index - 1
        return self.entries[start:start + limit]

    def append(self, entries):
        if not entries:
            return
        with open(self.dir / "log.jsonl", "a", encoding="utf-8") as f:
            for e in entries:
                f.write(json.dumps(e) + "\n")
            f.flush()
            if self.fsync:
                os.fsync(f.fileno())
        self.entries.extend(entries)

    def truncate_from(self, index):
        """Delete the entry at `index` and everything after it (a conflicting, uncommitted tail)."""
        self.entries = self.entries[:index - self.snapshot_index - 1]
        self._rewrite_log()

    # ---------- snapshots ----------
    def install_snapshot(self, index, term, data):
        """Replace every entry up to `index` with a snapshot of the state machine (log compaction)."""
        if index <= self.snapshot_index:
            return
        keep = []
        if index <= self.last_index() and self.term_at(index) == term:
            keep = self.entries[index - self.snapshot_index:]   # we have this point: keep what follows
        self._write_atomic("snapshot.json", {"index": index, "term": term, "data": data})
        self.snapshot_index, self.snapshot_term, self.snapshot_data = index, term, data
        self.entries = keep
        self._rewrite_log()
