# membership.py (Member 2)
# JOIN / WELCOME / HEARTBEAT / LEAVE + crash detection.
# Payloads are UTF-8 JSON.
#
# JOIN      {id, name, addr, relay, manifests}   new peer -> contact peer (request)
#           the contact peer then forwards it to everyone else with relay=true
# WELCOME   {peers:[{id,name,addr}], manifests, chunk_map, history}   reply to JOIN
# HEARTBEAT {id, name, addr}   sent to every peer each hb_interval, NOT reliable
# LEAVE     {id}               graceful exit

import json
import threading
import time

JOIN, LEAVE, HEARTBEAT, CHAT, ACK, WELCOME = 1, 2, 3, 4, 5, 8


def _enc(obj):
    return json.dumps(obj, separators=(",", ":")).encode("utf-8")


def _dec(data):
    try:
        return json.loads(data.decode("utf-8"))
    except Exception:
        return None


def _addr(a):
    return tuple(a) if a else None


class Membership:
    def __init__(self, my_id, router, table, name="",
                 get_manifests=None,    # () -> {file_id: manifest}
                 on_manifests=None,     # ({file_id: manifest}) -> None
                 chunk_map_fn=None,     # (manifests, peers) -> chunk map (Member 3's full_chunk_map)
                 get_history=None,      # () -> list of chat messages
                 on_history=None,       # (list) -> None
                 hb_interval=1.0, peer_timeout=4.0):
        self.me, self.t, self.table, self.name = my_id, router, table, name
        self.get_manifests = get_manifests
        self.on_manifests = on_manifests
        self.chunk_map_fn = chunk_map_fn
        self.get_history = get_history
        self.on_history = on_history
        self.hb_interval = hb_interval
        self.peer_timeout = peer_timeout
        self.chunk_map = {}                 # last chunk map received in a WELCOME
        self._left = {}                     # peers that sent LEAVE: id -> time
        self._stop = threading.Event()
        for mt in (JOIN, LEAVE, HEARTBEAT, WELCOME):
            router.route(mt, self._handle)

    # ---------- helpers ----------
    def _info(self):
        return {"id": self.me, "name": self.name, "addr": self.table.get_addr(self.me)}

    def _send_quiet(self, peer, msg_type, payload):
        """Best-effort send (heartbeats must not be retransmitted)."""
        fn = getattr(self.t, "send_unreliable", None) or self.t.send
        try:
            fn(peer, msg_type, payload)
        except Exception:
            pass

    # ---------- joining (new peer side) ----------
    def join(self, bootstrap, timeout=3.0, retries=3):
        """Send JOIN to one existing peer and wait for WELCOME."""
        manifests = (self.get_manifests() if self.get_manifests else {}) or {}
        payload = _enc({**self._info(), "relay": False, "manifests": manifests})
        for _ in range(retries):
            reply = self.t.request(bootstrap, JOIN, payload, timeout)
            if reply and reply[0] == WELCOME:
                self._apply_welcome(_dec(reply[1]))
                return True
        return False

    def _apply_welcome(self, w):
        if not w:
            return
        # manifests/history first, so storage already knows the files
        # when the 'joined' callback fires
        if w.get("manifests") and self.on_manifests:
            self.on_manifests(w["manifests"])
        if w.get("history") and self.on_history:
            self.on_history(w["history"])
        self.chunk_map = {fid: {int(i): owners for i, owners in cm.items()}
                          for fid, cm in (w.get("chunk_map") or {}).items()}
        items = [(p["id"], _addr(p.get("addr")), p.get("name", ""))
                 for p in w.get("peers", []) if p["id"] != self.me]
        self.table.add_peers(items)

    # ---------- incoming ----------
    def _handle(self, sender, msg_type, payload, req_id):
        if self.table.has(sender):
            self.table.touch(sender)        # any packet proves the peer is alive
        if msg_type == JOIN:
            return self._on_join(payload, req_id)
        if msg_type == HEARTBEAT:
            self._on_heartbeat(sender, payload)
        elif msg_type == LEAVE:
            self._on_leave(sender, payload)
        return None

    def _on_join(self, payload, req_id):
        d = _dec(payload)
        if not d or "id" not in d:
            return None
        pid = d["id"]
        self._left.pop(pid, None)
        if d.get("manifests") and self.on_manifests:
            self.on_manifests(d["manifests"])
        self.table.add_peers([(pid, _addr(d.get("addr")), d.get("name", ""))])
        if d.get("relay"):
            return None                     # just a forwarded announcement
        # I am the contact peer: tell everyone else, then welcome the newcomer
        d["relay"] = True
        relay = _enc(d)
        others = [p for p in self.table.others() if p != pid]
        threading.Thread(target=self._relay, args=(others, relay), daemon=True).start()
        return (WELCOME, self._build_welcome())

    def _relay(self, peers, payload):
        for p in peers:
            try:
                self.t.send(p, JOIN, payload)
            except Exception:
                pass

    def _build_welcome(self):
        manifests = (self.get_manifests() if self.get_manifests else {}) or {}
        peers = self.table.get_peers()
        cmap = self.chunk_map_fn(manifests, peers) if self.chunk_map_fn else {}
        history = (self.get_history() if self.get_history else []) or []
        return _enc({
            "peers": [{"id": p, "name": self.table.get_name(p),
                       "addr": self.table.get_addr(p)} for p in peers],
            "manifests": manifests, "chunk_map": cmap, "history": history})

    def _on_heartbeat(self, sender, payload):
        d = _dec(payload) or {}
        pid = d.get("id", sender)
        if self.table.has(pid):
            self.table.touch(pid)
            return
        if time.monotonic() - self._left.get(pid, -99) < 3 * self.peer_timeout:
            return                          # a late heartbeat from a peer that just left
        self.table.add_peers([(pid, _addr(d.get("addr")), d.get("name", ""))])

    def _on_leave(self, sender, payload):
        d = _dec(payload) or {}
        pid = d.get("id", sender)
        self._left[pid] = time.monotonic()
        self.table.remove_peer(pid)

    # ---------- background loop ----------
    def start(self):
        self._stop.clear()
        threading.Thread(target=self._loop, daemon=True).start()

    def _loop(self):
        while not self._stop.is_set():
            hb = _enc(self._info())
            for p in self.table.others():
                self._send_quiet(p, HEARTBEAT, hb)
            for p in self.table.expired(self.peer_timeout):
                self.table.remove_peer(p)   # crash detected -> 'left' callbacks fire
            self._stop.wait(self.hb_interval)

    def leave(self):
        payload = _enc({"id": self.me})
        for p in self.table.others():
            self._send_quiet(p, LEAVE, payload)
        self._stop.set()

    def stop(self):
        self._stop.set()