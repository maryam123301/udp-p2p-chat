# storage_service.py
# Connects StorageManager to the transport.

import threading

from storage_manager import StorageManager
from messages import (pack_chunk_request, unpack_chunk_request,
                      pack_chunk_data, unpack_chunk_data,
                      pack_chunk_not_found, unpack_chunk_store)
from fake_transport import (CHUNK_STORE, CHUNK_REQUEST,
                            CHUNK_DATA, CHUNK_NOT_FOUND, ACK)


class StorageService:
    def __init__(self, my_id, transport):
        self.me = my_id
        self.t = transport
        self.sm = StorageManager(my_id, self._send_store, self._request_chunk)
        self.peers = [my_id]                       # current peer list
        self.t.on_message(self._handle)

    # ---------- outgoing (used by StorageManager) ----------
    def _send_store(self, peer, fid, idx, data):
        reply = self.t.request(peer, CHUNK_STORE,
                               pack_chunk_data(fid, idx, data), timeout=3.0)
        return reply is not None and reply[0] == ACK

    def _request_chunk(self, peer, fid, idx):
        reply = self.t.request(peer, CHUNK_REQUEST,
                               pack_chunk_request(fid, idx), timeout=3.0)
        if reply is None or reply[0] != CHUNK_DATA:
            return None
        _, _, data = unpack_chunk_data(reply[1])
        return data

    # ---------- incoming messages ----------
    def _handle(self, sender, msg_type, payload, req_id):
        if msg_type == CHUNK_REQUEST:
            fid, idx = unpack_chunk_request(payload)
            kind, data = self.sm.handle_chunk_request(fid, idx)
            if kind == "CHUNK_DATA":
                return (CHUNK_DATA, pack_chunk_data(fid, idx, data))
            return (CHUNK_NOT_FOUND, pack_chunk_not_found(fid, idx))

        if msg_type == CHUNK_STORE:
            fid, idx, data = unpack_chunk_store(payload)
            ok = self.sm.handle_chunk_store(fid, idx, data)
            return (ACK, b"") if ok else (CHUNK_NOT_FOUND, b"")
        return None

    # ---------- peer table callbacks (from Member 2) ----------
    def update_peers(self, new_peers):
        old = self.peers
        self.peers = list(new_peers)
        if self.me not in old:                     # I have just joined
            return self.sm.on_peer_joined(old, self.peers)
        if len(self.peers) < len(old):             # someone left
            return self.sm.on_peer_left(old, self.peers)
        return self.sm.on_peer_joined(old, self.peers)

    def update_peers_async(self, new_peers):
        """Run in a separate thread so the receiver thread is not blocked."""
        t = threading.Thread(target=self.update_peers,
                             args=(new_peers,), daemon=True)
        t.start()
        return t

    # ---------- for the demo / CLI ----------
    def status(self):
        """Which chunks of which file this peer holds."""
        held = {}
        for fid, idx in self.sm.store.list_chunks():
            name = self.sm.manifests.get(fid, {}).get("name", fid)
            held.setdefault(name, []).append(idx)
        return {
            "peer": self.me,
            "files": {n: sorted(v) for n, v in held.items()},
            "total_chunks": sum(len(v) for v in held.values()),
            "kb_used": round(self.sm.store.bytes_used() / 1024),
        }