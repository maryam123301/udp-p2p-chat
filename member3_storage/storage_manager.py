# storage_manager.py
from chunker import read_chunks, make_manifest
from placement import owners
from chunk_store import ChunkStore
from config import REPLICAS


class StorageManager:
    def __init__(self, my_id, send_store_fn=None, request_chunk_fn=None):
        """
        send_store_fn(peer_id, file_id, idx, data) -> bool      (CHUNK_STORE + ACK)
        request_chunk_fn(peer_id, file_id, idx)   -> bytes|None (CHUNK_REQUEST/DATA)
        Both are provided by the transport layer (other members).
        """
        self.me = my_id
        self.store = ChunkStore(my_id)
        self.manifests = {}                 # file_id -> manifest
        self.send_store = send_store_fn
        self.request_chunk = request_chunk_fn
        self.last_seed_failures = []        # (chunk_idx, peer) that could not be sent

    # ---------- 1. Share a file (seeding) ----------
    def seed_file(self, path, name, peers):
        m = make_manifest(path, name)
        self.manifests[m["file_id"]] = m
        self.last_seed_failures = []
        for idx, data in read_chunks(path):
            for p in owners(m["file_id"], idx, peers):
                if p == self.me:
                    self.store.put(m["file_id"], idx, data, m["hashes"][idx])
                    continue
                ok = False
                for _ in range(3):          # up to 3 attempts
                    if self.send_store(p, m["file_id"], idx, data):
                        ok = True
                        break
                if not ok:
                    self.last_seed_failures.append((idx, p))
            # A chunk that is not assigned to me is never kept,
            # so the file's owner does not end up holding the whole file.
        return m

    # ---------- 2. Serving requests ----------
    def handle_chunk_request(self, file_id, idx):
        data = self.store.get(file_id, idx)
        if data is None:
            return ("CHUNK_NOT_FOUND", None)
        return ("CHUNK_DATA", data)

    def handle_chunk_store(self, file_id, idx, data):
        m = self.manifests.get(file_id)
        if not m or not (0 <= idx < m["num_chunks"]):
            return False
        return self.store.put(file_id, idx, data, m["hashes"][idx])

    # ---------- 3. Join / leave: what do I need to do? ----------
    def plan(self, old_peers, new_peers):
        """
        Compare the old and new peer lists.
        Returns tasks: chunks I should now hold but don't have,
        with the peers who can give them to me.
        """
        tasks = []
        for fid, m in self.manifests.items():
            for idx in range(m["num_chunks"]):
                should_hold = self.me in owners(fid, idx, new_peers)
                if should_hold and not self.store.has(fid, idx):
                    old_holders = owners(fid, idx, old_peers)
                    sources = [p for p in old_holders
                               if p in new_peers and p != self.me]
                    # fallback: ask everyone else, in case old owners are gone
                    sources += [p for p in new_peers
                                if p not in sources and p != self.me]
                    tasks.append((fid, idx, sources))
        return tasks

    def run_tasks(self, tasks):
        """Fetch missing chunks. Tries each source until one works."""
        done = failed = 0
        for fid, idx, sources in tasks:
            m = self.manifests[fid]
            ok = False
            for src in sources:
                data = self.request_chunk(src, fid, idx)
                if data is not None and self.store.put(fid, idx, data, m["hashes"][idx]):
                    ok = True
                    break
            done += ok
            failed += (not ok)
        return done, failed

    def on_peer_joined(self, old_peers, new_peers):
        # new peer taking over its share: it calls this after WELCOME
        return self.run_tasks(self.plan(old_peers, new_peers))

    def on_peer_left(self, old_peers, new_peers):
        # re-replication: chunks that lost a replica get a new owner
        return self.run_tasks(self.plan(old_peers, new_peers))