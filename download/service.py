"""Step 7: the single object the rest of the team plugs into.

Nothing here imports another member's code. Their functions are passed in:

    request_fn(peer, msg_type, payload, timeout) -> reply or None   (Member 1)
    get_peers() -> list of 16-hex peer ids (with or without our own id)  (Member 2)
    get_manifests() -> {file_id: manifest_dict} or [manifest_dict]  (Member 3)
    owners_fn(file_id, chunk_idx, peers) -> [peer ids]              (Member 3)
    local_chunk_fn(file_id, idx) -> bytes or None  (optional, our own stored chunks)
"""
import hashlib
import threading
from typing import Callable, Dict, Iterable, List, Optional

from . import config
from .api import DownloadReport
from .downloader import ParallelDownloader
from .errors import DownloadError, ManifestError
from .metrics import summarize
from .reassembler import save_file
from .types import Manifest


class FileNotFound(DownloadError):
    """No shared file matches the name or id."""


class AmbiguousFile(DownloadError):
    """The name or id prefix matches more than one file."""


class _Transport:
    """Adds the optional peer-id conversion (hex string -> whatever Member 1 wants)."""
    def __init__(self, fn, conv):
        self._fn, self._conv = fn, conv

    def request(self, peer, msg_type, payload, timeout):
        return self._fn(self._conv(peer) if self._conv else peer, msg_type, payload, timeout)


class DownloadService:
    def __init__(
        self,
        request_fn: Callable,
        get_peers: Callable[[], List[str]],
        get_manifests: Callable[[], object],
        owners_fn: Callable,
        my_id: str,
        out_dir: str,
        max_workers: int = config.MAX_PARALLEL_TOTAL,
        timeout: float = config.REQUEST_TIMEOUT,
        peer_to_wire: Optional[Callable[[str], object]] = None,
        local_chunk_fn: Optional[Callable[[str, int], Optional[bytes]]] = None,
    ):
        self._transport = _Transport(request_fn, peer_to_wire)
        self._get_peers = get_peers
        self._get_manifests = get_manifests
        self._owners = owners_fn
        self._local_chunk_fn = local_chunk_fn
        self.my_id = my_id
        self.out_dir = out_dir
        self.max_workers = max_workers
        self.timeout = timeout
        self._active: Dict[str, ParallelDownloader] = {}
        self._lock = threading.Lock()
        self.last_report: Optional[DownloadReport] = None

    # ---------- Member 2 hooks ----------
    def on_peers_changed(self, peers: Iterable[str]) -> None:
        """Pass this to on_peer_joined and on_peer_left (they give the full peer list)."""
        peers = self._full_peers(peers)
        with self._lock:
            active = list(self._active.values())
        for d in active:
            d.update_peers(peers)

    def _full_peers(self, peers: Iterable[str]) -> List[str]:
        """Placement is computed over the FULL peer set, including ourselves.
        (The scheduler itself never asks us for chunks.) Same sorted list on every peer."""
        return sorted(set(peers) | {self.my_id})

    def _local_chunks(self, m: Manifest) -> Dict[int, bytes]:
        """Chunks we already hold in local storage (Member 3), verified before use."""
        have: Dict[int, bytes] = {}
        if not self._local_chunk_fn:
            return have
        for idx in range(m.num_chunks):
            try:
                data = self._local_chunk_fn(m.file_id, idx)
            except Exception:
                continue
            if (data is not None and len(data) == m.chunk_len(idx)
                    and hashlib.sha256(data).hexdigest() == m.hashes[idx]):
                have[idx] = bytes(data)
        return have

    def attach(self, on_peer_joined: Callable, on_peer_left: Callable) -> None:
        on_peer_joined(self.on_peers_changed)
        on_peer_left(self.on_peers_changed)

    # ---------- files ----------
    def list_files(self) -> List[Manifest]:
        raw = self._get_manifests() or []
        items = raw.values() if isinstance(raw, dict) else raw
        out = []
        for it in items:
            try:
                out.append(it if isinstance(it, Manifest) else Manifest.from_dict(it))
            except ManifestError:
                continue          # a broken manifest must not hide the good ones
        return sorted(out, key=lambda m: m.name.lower())

    def find(self, query: str) -> Manifest:
        q = query.strip().lower()
        files = self.list_files()
        for test in (
            lambda m: m.file_id == q,
            lambda m: len(q) >= 4 and m.file_id.startswith(q),
            lambda m: m.name.lower() == q,
            lambda m: m.name.lower().startswith(q),
        ):
            hits = [m for m in files if test(m)]
            if len(hits) == 1:
                return hits[0]
            if len(hits) > 1:
                raise AmbiguousFile(f"'{query}' matches: " + ", ".join(m.name for m in hits))
        raise FileNotFound(f"no shared file matches '{query}'")

    # ---------- download ----------
    def download(self, query: str, on_progress: Optional[Callable[[int, int], None]] = None) -> DownloadReport:
        m = self.find(query)
        peers = self._full_peers(self._get_peers())
        d = ParallelDownloader(self._transport, m, peers, self._owners, my_id=self.my_id,
                               already_have=self._local_chunks(m),
                               max_workers=self.max_workers, timeout=self.timeout,
                               on_progress=on_progress)
        with self._lock:
            self._active[m.file_id] = d
        try:
            chunks = d.download()
            path = save_file(m, chunks, self.out_dir)
        finally:
            with self._lock:
                self._active.pop(m.file_id, None)
        self.last_report = DownloadReport(path, m, d.stats, d)
        return self.last_report

    # ---------- command line (Member 2 calls this from their CLI loop) ----------
    def handle_command(self, line: str) -> Optional[str]:
        """Returns text to print, or None if the line is not one of our commands."""
        parts = line.strip().split(None, 1)
        if not parts or parts[0] not in ("/files", "/download", "/dlstats"):
            return None
        cmd = parts[0]
        if cmd == "/files":
            files = self.list_files()
            if not files:
                return "No shared files."
            return "\n".join(f"{m.file_id}  {m.size / (1024 * 1024):7.2f} MB  {m.name}" for m in files)
        if cmd == "/dlstats":
            if not self.last_report:
                return "No download yet."
            return self._format(self.last_report)
        if len(parts) < 2:
            return "Usage: /download <file name or id>"
        try:
            rep = self.download(parts[1])
        except DownloadError as e:
            return f"Download failed: {e}"
        return "Saved " + self._format(rep)

    @staticmethod
    def _format(rep: DownloadReport) -> str:
        s = summarize(rep.stats, rep.manifest)
        return (f"{rep.path}\n  {s['size_mb']} MB in {s['elapsed_s']} s ({s['throughput_mb_s']} MB/s), "
                f"{s['sources_used']} sources, {s['failovers']} failovers, "
                f"{s['timeouts']} timeouts, {s['bad_hash']} bad hashes, dead peers: {s['dead_peers']}")