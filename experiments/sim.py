"""Simulated network for the experiments (no real UDP needed)."""
import hashlib
import struct
import threading
import time

from download import config
from download.types import Manifest

CS = 64 * 1024


def make_file(n_chunks: int, file_id: str = "a3f91c0d22b8e714"):
    data = b"".join(bytes([(i * 7) % 251 + 1]) * CS for i in range(n_chunks))
    chunks = [data[i:i + CS] for i in range(0, len(data), CS)]
    m = Manifest.from_dict({
        "file_id": file_id, "name": "sim.bin", "size": len(data), "chunk_size": CS,
        "num_chunks": len(chunks), "hashes": [hashlib.sha256(c).hexdigest() for c in chunks]})
    return data, chunks, m


def make_peers(n: int):
    return [f"{i + 1:016x}" for i in range(n)]


def make_owners(n_peers: int):
    """Every chunk on 2 peers (1 if only one peer exists), like Member 3's placement."""
    def owners(fid, idx, peers):
        ps = peers[:n_peers]
        out = []
        for p in (ps[idx % len(ps)], ps[(idx + 1) % len(ps)]):
            if p not in out:
                out.append(p)
        return out
    return owners


class SimNet:
    """Each reply takes `latency` seconds. A killed peer never answers (caller waits the full timeout)."""
    def __init__(self, chunks, latency=0.05):
        self.chunks, self.latency = chunks, latency
        self.dead = set()
        self.kill_time = {}
        self.lock = threading.Lock()

    def kill(self, peer):
        with self.lock:
            self.dead.add(peer)
            self.kill_time[peer] = time.monotonic()

    def request(self, peer, msg_type, payload, timeout):
        if peer in self.dead:
            time.sleep(timeout)
            return None
        time.sleep(self.latency)
        if peer in self.dead:          # died while we were waiting
            return None
        fid, idx = struct.unpack("!8sI", payload)
        return (config.CHUNK_DATA, payload + self.chunks[idx])