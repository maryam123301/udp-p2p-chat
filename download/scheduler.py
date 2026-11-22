import threading
from collections import defaultdict
from typing import Callable, Dict, Iterable, List, Optional, Set, Tuple

from . import config
from .types import FetchStatus, Manifest

OwnersFn = Callable[[str, int, List[str]], List[str]]   # owners(file_id, chunk_idx, peers)


class ChunkScheduler:
    def __init__(
        self,
        manifest: Manifest,
        peers: Iterable[str],
        owners_fn: OwnersFn,
        my_id: Optional[str] = None,
        already_have: Iterable[int] = (),
        max_per_peer: int = config.MAX_PER_PEER,
        max_peer_fails: int = config.MAX_PEER_FAILS,
        max_rounds: int = config.MAX_ROUNDS,
    ):
        self.m = manifest
        self._peers: List[str] = list(peers)
        self._owners = owners_fn
        self._me = my_id
        self._max_per_peer = max_per_peer
        self._max_fails = max_peer_fails
        self._max_rounds = max_rounds

        self._lock = threading.Lock()
        have = set(already_have)
        self._done: Set[int] = set(have)
        self._pending: Set[int] = set(range(manifest.num_chunks)) - have
        self._failed: Set[int] = set()
        self._inflight: Dict[int, str] = {}
        self._tried: Dict[int, Set[str]] = defaultdict(set)
        self._rounds: Dict[int, int] = defaultdict(int)
        self._load: Dict[str, int] = defaultdict(int)
        self._fails: Dict[str, int] = defaultdict(int)
        self._dead: Set[str] = set()

    # ---------- helpers (call with lock held) ----------
    def _alive(self) -> List[str]:
        return [p for p in self._peers if p not in self._dead and p != self._me]

    def _candidates(self, idx: int) -> List[str]:
        alive = set(self._alive())
        owners = self._owners(self.m.file_id, idx, list(self._peers))
        return [p for p in owners if p in alive]

    # ---------- public API ----------
    def next_task(self) -> Optional[Tuple[int, str]]:
        """Return (chunk_idx, peer) to fetch now, or None if nothing is available right now."""
        with self._lock:
            ready = [i for i in self._pending if i not in self._inflight]
            cand = {i: self._candidates(i) for i in ready}
            # most constrained chunk first, lowest index as tie-break
            for idx in sorted(ready, key=lambda i: (len(cand[i]), i)):
                owners = cand[idx]
                if not owners:
                    self._pending.discard(idx)
                    self._failed.add(idx)
                    continue
                untried = [p for p in owners if p not in self._tried[idx]]
                if not untried:
                    if self._rounds[idx] < self._max_rounds:
                        self._rounds[idx] += 1
                        self._tried[idx].clear()
                        untried = list(owners)
                    else:
                        self._pending.discard(idx)
                        self._failed.add(idx)
                        continue
                free = [p for p in untried if self._load[p] < self._max_per_peer]
                if not free:
                    continue  # replicas are busy; try another chunk
                peer = min(free, key=lambda p: (self._load[p], p))
                self._inflight[idx] = peer
                self._load[peer] += 1
                self._tried[idx].add(peer)
                return idx, peer
            return None

    def report(self, idx: int, peer: str, status: FetchStatus) -> bool:
        """Report the outcome of a task. Returns True if this call marked `peer` dead."""
        with self._lock:
            self._inflight.pop(idx, None)
            self._load[peer] = max(0, self._load[peer] - 1)
            if status is FetchStatus.OK:
                self._pending.discard(idx)
                self._done.add(idx)
                self._fails[peer] = 0
                return False
            if status is FetchStatus.NOT_FOUND:
                return False  # peer is alive, it just lacks this chunk
            self._fails[peer] += 1
            if self._fails[peer] >= self._max_fails and peer not in self._dead:
                self._dead.add(peer)
                return True
            return False

    def update_peers(self, peers: Iterable[str]) -> None:
        """Call from on_peer_joined / on_peer_left with the full current peer list."""
        with self._lock:
            new = list(peers)
            old = set(self._peers)
            self._peers = new
            # a peer that left and came back gets a clean slate
            self._dead = {p for p in self._dead if p in old and p in set(new)}
            for p in new:
                if p not in old:
                    self._fails[p] = 0
            # chunks that were hopeless may now have owners again
            for idx in list(self._failed):
                self._failed.discard(idx)
                self._pending.add(idx)
                self._tried[idx].clear()
                self._rounds[idx] = 0

    def is_finished(self) -> bool:
        with self._lock:
            return not self._pending and not self._inflight

    def is_complete(self) -> bool:
        with self._lock:
            return len(self._done) == self.m.num_chunks

    def failed_chunks(self) -> List[int]:
        with self._lock:
            return sorted(self._failed)

    def done_count(self) -> int:
        with self._lock:
            return len(self._done)

    def dead_peers(self) -> List[str]:
        with self._lock:
            return sorted(self._dead)