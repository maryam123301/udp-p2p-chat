# node.py (Member 2) - wires one complete peer
import os
import queue
import random
import sys
import threading
import time

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
for p in (os.path.join(ROOT, "member3_storage"), ROOT, HERE):
    if p not in sys.path:
        sys.path.insert(0, p)

from router import MessageRouter
from peer_table import PeerTable
from membership import Membership
from chat import Chat
from storage_service import StorageService      # Member 3
from chunker import make_manifest               # Member 3
from placement import owners, full_chunk_map    # Member 3


def _load_download_service():                   # Member 4
    import importlib
    import pkgutil
    pkg = importlib.import_module("download")
    for info in pkgutil.iter_modules(list(pkg.__path__)):
        try:
            mod = importlib.import_module(f"download.{info.name}")
        except Exception:
            continue
        if hasattr(mod, "DownloadService"):
            return mod.DownloadService
    raise ImportError("DownloadService not found in the download/ folder")


def ensure_samples(peer_name, folder="samples"):
    """Two sample files per peer (2.5 MB and 3 MB), same idea as Member 3's make_samples.py."""
    os.makedirs(folder, exist_ok=True)
    n = int(peer_name[-1]) if peer_name[-1].isdigit() else 0
    out = []
    for suffix, mb, seed in (("a", 2.5, n * 10 + 1), ("b", 3.0, n * 10 + 2)):
        fname = f"{peer_name}_{suffix}.bin"
        path = os.path.join(folder, fname)
        if not os.path.exists(path):
            with open(path, "wb") as f:
                f.write(random.Random(seed).randbytes(int(mb * 1024 * 1024)))
        out.append((path, fname))
    return out


class Node:
    def __init__(self, name, transport, my_id, addr, files=(), out_dir=None,
                 on_chat=None, min_seed_peers=4, hb_interval=1.0, peer_timeout=4.0):
        DownloadService = _load_download_service()
        self.name, self.id = name, my_id
        self.files = list(files)
        self.min_seed_peers = min_seed_peers
        self._seeded = False
        self.seed_done = threading.Event()      # set when my files are fully distributed

        self.router = MessageRouter(transport)
        self.table = PeerTable(my_id, addr, name)
        self.chat = Chat(my_id, self.router, self.table, name, on_message=on_chat)
        self.storage = StorageService(my_id, self.router)

        # my own files: manifests are known before JOIN so JOIN can carry them
        for path, fname in self.files:
            m = make_manifest(path, fname)
            self.storage.sm.manifests[m["file_id"]] = m

        self.membership = Membership(
            my_id, self.router, self.table, name,
            get_manifests=lambda: dict(self.storage.sm.manifests),
            on_manifests=self._on_manifests,
            chunk_map_fn=full_chunk_map,
            get_history=self.chat.get_history, on_history=self.chat.on_history,
            hb_interval=hb_interval, peer_timeout=peer_timeout)

        self.download = DownloadService(
            request_fn=self.router.request,
            get_peers=self.table.get_peers,
            get_manifests=lambda: dict(self.storage.sm.manifests),
            owners_fn=owners, my_id=my_id,
            out_dir=out_dir or os.path.join("downloads", name),
            local_chunk_fn=lambda fid, idx: self.storage.sm.store.get(fid, idx))
        self.download.attach(self.table.on_peer_joined, self.table.on_peer_left)

        # storage work (copying chunks) must not block the network, so it has its own thread
        self._q = queue.Queue()
        self.table.on_peer_joined(self._q.put)
        self.table.on_peer_left(self._q.put)
        threading.Thread(target=self._storage_worker, daemon=True).start()

    def _on_manifests(self, manifests):
        for fid, m in (manifests or {}).items():
            self.storage.sm.manifests.setdefault(fid, m)

    def _storage_worker(self):
        while True:
            peers = self._q.get()
            try:
                while True:                       # only the newest peer list matters
                    peers = self._q.get_nowait()
            except queue.Empty:
                pass
            try:
                if not self._seeded:
                    if len(peers) < self.min_seed_peers:
                        # group still forming: nothing is stored yet, so nothing to take over
                        self.storage.peers = list(peers)
                        continue
                    self._seeded = True
                    if len(peers) - 1 >= self.min_seed_peers:
                        self.storage.update_peers(peers)   # joined a formed group: take my share
                    else:
                        self.storage.peers = list(peers)   # the group has just formed
                    threading.Thread(target=self._seed, daemon=True).start()
                else:
                    self.storage.update_peers(peers)       # join/leave: take over or re-replicate
            except Exception as e:
                print(f"[{self.name}] storage error: {e!r}")

    def _seed(self):
        """Share my own files. Runs in its own thread so re-replication is never blocked."""
        time.sleep(1.0)                           # let everyone learn my manifests
        for path, fname in self.files:
            try:
                self.storage.sm.seed_file(path, fname, self.table.get_peers())
            except Exception as e:
                print(f"[{self.name}] seeding error: {e!r}")
        self.seed_done.set()

    # ---------- life cycle ----------
    def start(self):
        self.membership.start()

    def join(self, bootstrap_id):
        return self.membership.join(bootstrap_id)

    def leave(self):
        self.membership.leave()

    def kill(self):
        self.membership.stop()