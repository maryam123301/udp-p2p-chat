# chat.py (Member 2)
# Group chat + private messages.
# CHAT payload (JSON): {id, from, name, seq, ts, text, [to]}
#  - group message: per-sender seq (1,2,3...). Receiver delivers in order,
#    drops duplicates, buffers out-of-order ones. If a gap never fills
#    (gap_timeout), it skips the gap so chat never freezes.
#  - private message: has "to"; only that peer shows it; deduplicated by id.
# Sending uses one queue + thread per destination peer, so one slow or dead
# peer never blocks the others and each peer receives messages in send order.

import json
import queue
import threading
import time

CHAT = 4
HISTORY_LIMIT = 50


def _enc(obj):
    return json.dumps(obj, separators=(",", ":")).encode("utf-8")


def _dec(data):
    try:
        return json.loads(data.decode("utf-8"))
    except Exception:
        return None


class Chat:
    def __init__(self, my_id, router, table, name="", on_message=None, gap_timeout=3.0):
        self.me, self.t, self.table, self.name = my_id, router, table, name
        self.on_message = on_message or self._default_display
        self.gap_timeout = gap_timeout
        self._lock = threading.RLock()
        self._my_seq = 0
        self._pm_counter = 0
        self._state = {}            # sender -> {"expected", "buf", "gap_since"}
        self._seen_pm = set()
        self._history = []          # delivered group messages, newest last
        self._outbox = {}           # peer -> Queue
        self.latencies = []         # seconds, for the report graph
        router.route(CHAT, self._handle)
        threading.Thread(target=self._gap_loop, daemon=True).start()

    @staticmethod
    def _default_display(m):
        tag = "[PRIVATE] " if m.get("private") else ""
        print(f"\n{tag}{m.get('name') or m['from'][:6]}: {m['text']}")

    # ---------- sending ----------
    def _queue_for(self, peer):
        with self._lock:
            q = self._outbox.get(peer)
            if q is None:
                q = queue.Queue()
                self._outbox[peer] = q
                threading.Thread(target=self._sender, args=(peer, q), daemon=True).start()
            return q

    def _sender(self, peer, q):
        while True:
            payload = q.get()
            if not self.table.has(peer):
                continue                      # peer left: drop
            try:
                self.t.send(peer, CHAT, payload)   # reliable send (Member 1)
            except Exception:
                pass

    def send(self, text):
        """Group message to everybody."""
        with self._lock:
            self._my_seq += 1
            msg = {"id": f"{self.me}:{self._my_seq}", "from": self.me, "name": self.name,
                   "seq": self._my_seq, "ts": time.time(), "text": text}
            self._state_for(self.me)["expected"] = self._my_seq + 1
            self._record(msg)
            payload = _enc(msg)
            for p in self.table.others():
                self._queue_for(p).put(payload)
        self.on_message(msg)
        return msg

    def resolve(self, query):
        """Find a peer by name or id prefix. Returns peer id or None."""
        q = query.lower()
        others = self.table.others()
        by_name = [p for p in others if self.table.get_name(p).lower() == q]
        if len(by_name) == 1:
            return by_name[0]
        by_id = [p for p in others if p.startswith(q)]
        return by_id[0] if len(by_id) == 1 else None

    def send_private(self, query, text):
        peer = self.resolve(query)
        if peer is None:
            return None
        with self._lock:
            self._pm_counter += 1
            msg = {"id": f"{self.me}:pm:{self._pm_counter}", "from": self.me,
                   "name": self.name, "ts": time.time(), "text": text, "to": peer}
            self._queue_for(peer).put(_enc(msg))
        return msg

    # ---------- receiving ----------
    def _state_for(self, sender):
        return self._state.setdefault(sender, {"expected": 1, "buf": {}, "gap_since": None})

    def _handle(self, sender, msg_type, payload, req_id):
        d = _dec(payload)
        if not d or "id" not in d or "from" not in d:
            return None
        if d.get("to"):                                   # private message
            with self._lock:
                if d["to"] != self.me or d["id"] in self._seen_pm:
                    return None
                self._seen_pm.add(d["id"])
                self.latencies.append(time.time() - d.get("ts", time.time()))
                self.on_message({**d, "private": True})
            return None
        with self._lock:                                   # group message
            st = self._state_for(d["from"])
            seq = d.get("seq", 0)
            if seq < st["expected"] or seq in st["buf"]:
                return None                                # duplicate
            st["buf"][seq] = d
            self._flush(st)
        return None

    def _flush(self, st):
        progressed = False
        while st["expected"] in st["buf"]:
            self._deliver(st["buf"].pop(st["expected"]))
            st["expected"] += 1
            progressed = True
        if not st["buf"]:
            st["gap_since"] = None
        elif progressed or st["gap_since"] is None:
            st["gap_since"] = time.monotonic()

    def _deliver(self, msg):
        self._record(msg)
        self.latencies.append(time.time() - msg.get("ts", time.time()))
        self.on_message(msg)

    def _record(self, msg):
        self._history.append(msg)
        del self._history[:-HISTORY_LIMIT]

    def _gap_loop(self):
        """A missing message that never arrives must not block the chat forever."""
        while True:
            time.sleep(0.5)
            now = time.monotonic()
            with self._lock:
                for st in self._state.values():
                    if st["buf"] and st["gap_since"] and now - st["gap_since"] > self.gap_timeout:
                        st["expected"] = min(st["buf"])
                        self._flush(st)

    # ---------- history for joiners (used by Membership) ----------
    def get_history(self):
        with self._lock:
            return {"msgs": list(self._history),
                    "seqs": {s: st["expected"] - 1 for s, st in self._state.items()}}

    def on_history(self, h):
        if not isinstance(h, dict):
            return
        with self._lock:
            known = {m["id"] for m in self._history}
            for m in h.get("msgs", []):
                if m.get("id") in known:
                    continue
                self._record(m)
                self.on_message({**m, "history": True})
            for sender, last in (h.get("seqs") or {}).items():
                if sender == self.me:
                    continue
                st = self._state_for(sender)
                if last + 1 > st["expected"]:
                    st["expected"] = last + 1
                    for k in [k for k in st["buf"] if k < st["expected"]]:
                        del st["buf"][k]
                    self._flush(st)