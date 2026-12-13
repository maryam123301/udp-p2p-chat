# chunk_store.py
import os
import threading
from chunker import sha256_hex


class ChunkStore:
    def __init__(self, peer_id):
        self.dir = os.path.join("storage", peer_id)
        os.makedirs(self.dir, exist_ok=True)
        self.lock = threading.RLock()   # stops threads from touching files at the same time

    def _path(self, file_id, idx):
        return os.path.join(self.dir, f"{file_id}_{idx}.chunk")

    def has(self, file_id, idx):
        return os.path.exists(self._path(file_id, idx))

    def put(self, file_id, idx, data, expected_hash):
        """Store only if the hash matches. Returns True/False."""
        if sha256_hex(data) != expected_hash:
            return False
        with self.lock:
            with open(self._path(file_id, idx), "wb") as f:
                f.write(data)
        return True

    def get(self, file_id, idx):
        with self.lock:
            if not self.has(file_id, idx):
                return None
            with open(self._path(file_id, idx), "rb") as f:
                return f.read()

    def delete(self, file_id, idx):
        with self.lock:
            if self.has(file_id, idx):
                os.remove(self._path(file_id, idx))

    def list_chunks(self):
        with self.lock:
            out = []
            for name in os.listdir(self.dir):
                fid, idx = name.replace(".chunk", "").split("_")
                out.append((fid, int(idx)))
            return out

    def bytes_used(self):
        with self.lock:
            return sum(os.path.getsize(os.path.join(self.dir, n))
                       for n in os.listdir(self.dir))