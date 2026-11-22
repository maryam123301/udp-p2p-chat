"""Step 4: parallel multi-source download (worker pool)."""
import threading
import time
from typing import Callable, Dict, Iterable, List, Optional

from . import config
from .chunk_fetcher import fetch_chunk
from .errors import ChunkUnavailable
from .scheduler import ChunkScheduler, OwnersFn
from .types import DownloadStats, FetchStatus, Manifest


class ParallelDownloader:
    """Downloads every chunk of one file using several worker threads.

    transport  : object with request(peer, msg_type, payload, timeout)  (Member 1)
    owners_fn  : owners(file_id, chunk_idx, peers)                      (Member 3)
    on_progress: optional callback(done_chunks, total_chunks)
    """

    def __init__(
        self,
        transport,
        manifest: Manifest,
        peers: Iterable[str],
        owners_fn: OwnersFn,
        my_id: Optional[str] = None,
        already_have: Optional[Dict[int, bytes]] = None,
        max_workers: int = config.MAX_PARALLEL_TOTAL,
        timeout: float = config.REQUEST_TIMEOUT,
        on_progress: Optional[Callable[[int, int], None]] = None,
        idle_sleep: float = 0.01,
    ):
        self.m = manifest
        self.transport = transport
        self.timeout = timeout
        self.max_workers = max(1, max_workers)
        self.on_progress = on_progress
        self.idle_sleep = idle_sleep
        self.stats = DownloadStats()
        self.chunks: Dict[int, bytes] = dict(already_have or {})
        self.sched = ChunkScheduler(
            manifest, peers, owners_fn, my_id=my_id, already_have=self.chunks.keys()
        )
        self._cancel = threading.Event()
        self._chunks_lock = threading.Lock()

    # ---- control ----
    def update_peers(self, peers: Iterable[str]) -> None:
        """Wire this to Member 2's on_peer_joined / on_peer_left."""
        self.sched.update_peers(peers)

    def cancel(self) -> None:
        self._cancel.set()

    # ---- worker ----
    def _worker(self) -> None:
        while not self._cancel.is_set():
            task = self.sched.next_task()
            if task is None:
                if self.sched.is_finished():
                    return
                time.sleep(self.idle_sleep)
                continue
            idx, peer = task
            result = None
            try:
                result = fetch_chunk(self.transport, peer, self.m, idx, self.timeout)
            finally:
                # always release the slot, even on an unexpected exception
                status = result.status if result else FetchStatus.ERROR
                if self.sched.report(idx, peer, status):
                    self.stats.record_dead_peer(peer)
            self.stats.record(result)
            if result.status is FetchStatus.OK:
                with self._chunks_lock:
                    self.chunks[idx] = result.data
                if self.on_progress:
                    try:
                        self.on_progress(self.sched.done_count(), self.m.num_chunks)
                    except Exception:
                        pass
            else:
                self.stats.record_failover()  # this chunk will go to another replica

    # ---- main entry ----
    def download(self) -> Dict[int, bytes]:
        """Blocks until finished. Returns {chunk_idx: bytes}; raises ChunkUnavailable if any chunk is missing."""
        self.stats.start()
        n = min(self.max_workers, max(1, self.m.num_chunks))
        threads = [threading.Thread(target=self._worker, name=f"dl-{i}", daemon=True) for i in range(n)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        self.stats.stop()
        if not self.sched.is_complete():
            missing = sorted(set(range(self.m.num_chunks)) - set(self.chunks))
            raise ChunkUnavailable(f"chunks unavailable: {missing}")
        return dict(self.chunks)