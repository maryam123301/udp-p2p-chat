# fake_net.py (Member 2) - in-memory network for testing, same interface as the team contract
import itertools
import queue
import threading


class FakeNetwork:
    def __init__(self):
        self.nodes = {}

    def register(self, node):
        self.nodes[node.my_id] = node

    def remove(self, peer_id):              # simulate a crash
        node = self.nodes.pop(peer_id, None)
        if node:
            node.alive = False


class FakeTransport:
    def __init__(self, my_id, net):
        self.my_id, self.net = my_id, net
        self.handler = None
        self.alive = True
        self.pending = {}
        self._ids = itertools.count(1)
        net.register(self)

    def on_message(self, handler):
        self.handler = handler              # handler(sender, msg_type, payload, req_id)

    def send(self, peer, msg_type, payload):
        self._deliver(peer, msg_type, payload, 0)

    send_unreliable = send

    def request(self, peer, msg_type, payload, timeout=2.0):
        req_id = next(self._ids)
        q = queue.Queue()
        self.pending[req_id] = q
        self._deliver(peer, msg_type, payload, req_id)
        try:
            return q.get(timeout=timeout)
        except queue.Empty:
            return None
        finally:
            self.pending.pop(req_id, None)

    def _deliver(self, peer, msg_type, payload, req_id):
        target = self.net.nodes.get(peer)
        if target is None or not self.alive:
            return
        threading.Thread(target=target._on_receive,
                         args=(self.my_id, msg_type, payload, req_id),
                         daemon=True).start()

    def _on_receive(self, sender, msg_type, payload, req_id):
        if self.handler is None or not self.alive:
            return
        reply = self.handler(sender, msg_type, payload, req_id)
        if reply is not None and req_id:
            origin = self.net.nodes.get(sender)
            if origin and req_id in origin.pending:
                origin.pending[req_id].put(reply)