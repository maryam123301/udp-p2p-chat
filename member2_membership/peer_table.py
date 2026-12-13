# peer_table.py  (Member 2)
# Live list of peers. Thread-safe. Contract:
#   get_peers() -> sorted list of 16-hex peer ids (INCLUDING me)
#   on_peer_joined(cb), on_peer_left(cb) -> cb(full_peer_list)
# Callbacks run one at a time, in order, on a background thread,
# so slow callbacks (e.g. Member 3 copying chunks) never block the network.

import queue
import threading
import time


class PeerTable:
    def __init__(self, my_id, my_addr=None, my_name=""):
        self.me = my_id
        self._lock = threading.RLock()
        self._peers = {my_id: {"addr": my_addr, "name": my_name,
                               "last_seen": time.monotonic()}}
        self._joined_cbs = []
        self._left_cbs = []
        self._events = queue.Queue()
        threading.Thread(target=self._dispatch, daemon=True).start()

    # ---------- callbacks registration (contract) ----------
    def on_peer_joined(self, cb):
        self._joined_cbs.append(cb)

    def on_peer_left(self, cb):
        self._left_cbs.append(cb)

    # ---------- queries ----------
    def get_peers(self):
        with self._lock:
            return sorted(self._peers)

    def get_addr(self, peer_id):
        with self._lock:
            info = self._peers.get(peer_id)
            return info["addr"] if info else None

    def get_name(self, peer_id):
        with self._lock:
            info = self._peers.get(peer_id)
            return info["name"] if info else ""

    def has(self, peer_id):
        with self._lock:
            return peer_id in self._peers

    def others(self):
        """All peers except me."""
        return [p for p in self.get_peers() if p != self.me]

    # ---------- changes ----------
    def add_peer(self, peer_id, addr, name=""):
        """Returns True if the peer is new (callbacks fire), False if known."""
        with self._lock:
            if peer_id in self._peers:
                info = self._peers[peer_id]
                info["addr"] = addr or info["addr"]
                info["last_seen"] = time.monotonic()
                return False
            self._peers[peer_id] = {"addr": addr, "name": name,
                                    "last_seen": time.monotonic()}
            snapshot = sorted(self._peers)
        self._events.put(("joined", snapshot))
        return True

    def add_peers(self, items):
        """items: list of (peer_id, addr, name). One 'joined' event for the batch.
        Returns the list of peer ids that were new."""
        new = []
        with self._lock:
            for pid, addr, name in items:
                if pid in self._peers:
                    info = self._peers[pid]
                    info["addr"] = addr or info["addr"]
                    info["last_seen"] = time.monotonic()
                else:
                    self._peers[pid] = {"addr": addr, "name": name,
                                        "last_seen": time.monotonic()}
                    new.append(pid)
            snapshot = sorted(self._peers)
        if new:
            self._events.put(("joined", snapshot))
        return new

    def remove_peer(self, peer_id):
        """Returns True if the peer was removed. I cannot remove myself."""
        if peer_id == self.me:
            return False
        with self._lock:
            if peer_id not in self._peers:
                return False
            del self._peers[peer_id]
            snapshot = sorted(self._peers)
        self._events.put(("left", snapshot))
        return True

    def touch(self, peer_id):
        """Call whenever ANY packet arrives from this peer."""
        with self._lock:
            if peer_id in self._peers:
                self._peers[peer_id]["last_seen"] = time.monotonic()

    def expired(self, timeout):
        """Peers (not me) silent for more than `timeout` seconds."""
        now = time.monotonic()
        with self._lock:
            return [p for p, i in self._peers.items()
                    if p != self.me and now - i["last_seen"] > timeout]

    # ---------- background dispatcher ----------
    def _dispatch(self):
        while True:
            kind, snapshot = self._events.get()
            cbs = self._joined_cbs if kind == "joined" else self._left_cbs
            for cb in list(cbs):
                try:
                    cb(list(snapshot))
                except Exception as e:
                    print(f"[peer_table] callback error: {e!r}")