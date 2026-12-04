# fake_transport.py
# Small in-memory network shaped like the team contract (for testing only).
# When Member 1's real transport is ready, import that instead of this.

import threading
import queue
import itertools

CHUNK_STORE = 9
CHUNK_REQUEST = 6
CHUNK_DATA = 7
CHUNK_NOT_FOUND = 10
ACK = 5


class FakeNetwork:
    """One shared 'internet' for all peers."""
    def __init__(self):
        self.nodes = {}                    # peer_id -> FakeTransport

    def register(self, node):
        self.nodes[node.my_id] = node

    def remove(self, peer_id):             # simulate a peer crash
        self.nodes.pop(peer_id, None)


class FakeTransport:
    def __init__(self, my_id, net):
        self.my_id = my_id
        self.net = net
        self.handler = None
        self.pending = {}                  # req_id -> queue (waiting for a reply)
        self._ids = itertools.count(1)
        net.register(self)

    # ---- contract: on_message(handler) ----
    def on_message(self, handler):
        """handler(sender_id, msg_type, payload, req_id) -> reply (msg_type, payload) or None"""
        self.handler = handler

    # ---- contract: send(peer, msg_type, payload) ----
    def send(self, peer, msg_type, payload):
        self._deliver(peer, msg_type, payload, req_id=0)

    # ---- request(peer, msg_type, payload, timeout) -> (msg_type, payload) or None ----
    def request(self, peer, msg_type, payload, timeout=2.0):
        req_id = next(self._ids)
        q = queue.Queue()
        self.pending[req_id] = q
        self._deliver(peer, msg_type, payload, req_id)
        try:
            return q.get(timeout=timeout)
        except queue.Empty:
            return None                    # timeout / peer dead
        finally:
            self.pending.pop(req_id, None)

    def _deliver(self, peer, msg_type, payload, req_id):
        target = self.net.nodes.get(peer)
        if target is None:
            return                         # peer is not alive, packet is lost
        threading.Thread(
            target=target._on_receive,
            args=(self.my_id, msg_type, payload, req_id),
            daemon=True,
        ).start()

    def _on_receive(self, sender, msg_type, payload, req_id):
        if self.handler is None:
            return
        reply = self.handler(sender, msg_type, payload, req_id)
        if reply is not None and req_id:
            origin = self.net.nodes.get(sender)
            if origin and req_id in origin.pending:
                origin.pending[req_id].put(reply)