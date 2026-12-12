import threading #to make parallel pear working
import time #clock for measuring download time and all the time
from dataclasses import dataclass, field #Creates classes for storing data with less code,Customizes individual attributes in a dataclass
from enum import Enum #Defines a fixed set of named values or states.
from typing import Dict, List, Optional, Tuple #Used for type hinting to define data structures and specify which types of values a variable can hold, including optional values (None).

from .errors import ManifestError


@dataclass(frozen=True)
class Manifest:
    file_id: str            # 16 hex chars (8 bytes)
    name: str
    size: int
    chunk_size: int
    num_chunks: int
    hashes: Tuple[str, ...]  # lowercase hex SHA-256, one per chunk

    @staticmethod
    def from_dict(d: dict) -> "Manifest":
        try:
            file_id = str(d["file_id"]).lower()
            size = int(d["size"])
            chunk_size = int(d["chunk_size"])
            num_chunks = int(d["num_chunks"])
            hashes = tuple(str(h).lower() for h in d["hashes"])
            name = str(d["name"])
        except (KeyError, TypeError, ValueError) as e:
            raise ManifestError(f"bad manifest: {e!r}")
        if len(file_id) != 16 or any(c not in "0123456789abcdef" for c in file_id):
            raise ManifestError("file_id must be 16 hex chars")
        if chunk_size <= 0 or num_chunks <= 0 or size < 0:
            raise ManifestError("non-positive size fields")
        if len(hashes) != num_chunks:
            raise ManifestError("len(hashes) != num_chunks")
        if (size + chunk_size - 1) // chunk_size != num_chunks:
            raise ManifestError("size/chunk_size do not match num_chunks")
        return Manifest(file_id, name, size, chunk_size, num_chunks, hashes)

    def chunk_len(self, idx: int) -> int:
        """Expected byte length of chunk idx (the last one may be shorter)."""
        if not 0 <= idx < self.num_chunks:
            raise IndexError(idx)
        if idx < self.num_chunks - 1:
            return self.chunk_size
        return self.size - self.chunk_size * (self.num_chunks - 1)


class FetchStatus(Enum):
    OK = "ok"
    NOT_FOUND = "not_found"
    TIMEOUT = "timeout"
    BAD_HASH = "bad_hash"      # wrong length, wrong ids, or hash mismatch
    ERROR = "error"            # transport exception or malformed reply


@dataclass
class FetchResult:
    status: FetchStatus
    peer: str
    idx: int
    data: Optional[bytes] = None
    elapsed: float = 0.0


@dataclass
class DownloadStats:
    """Everything the report graphs need, collected during the download."""
    started: float = 0.0
    finished: float = 0.0
    bytes_by_peer: Dict[str, int] = field(default_factory=dict)
    chunks_ok: int = 0
    timeouts: int = 0
    not_found: int = 0
    bad_hash: int = 0
    errors: int = 0
    failovers: int = 0                       # chunk retried on a different replica
    dead_peers: List[Tuple[float, str]] = field(default_factory=list)  # (time, peer)
    _lock: threading.Lock = field(default_factory=threading.Lock, repr=False)

    def start(self) -> None:
        self.started = time.monotonic()

    def stop(self) -> None:
        self.finished = time.monotonic()

    @property
    def elapsed(self) -> float:
        end = self.finished or time.monotonic()
        return end - self.started if self.started else 0.0

    def record(self, r: FetchResult) -> None:
        with self._lock:
            if r.status is FetchStatus.OK:
                self.chunks_ok += 1
                self.bytes_by_peer[r.peer] = self.bytes_by_peer.get(r.peer, 0) + len(r.data or b"")
            elif r.status is FetchStatus.TIMEOUT:
                self.timeouts += 1
            elif r.status is FetchStatus.NOT_FOUND:
                self.not_found += 1
            elif r.status is FetchStatus.BAD_HASH:
                self.bad_hash += 1
            else:
                self.errors += 1

    def record_failover(self) -> None:
        with self._lock:
            self.failovers += 1

    def record_dead_peer(self, peer: str) -> None:
        with self._lock:
            self.dead_peers.append((time.monotonic(), peer))