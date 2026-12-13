"""Real UDP transport for the whole project (integration piece).

It gives Members 2, 3 and 4 the interface they all coded against:

    on_message(handler)            handler(sender, msg_type, payload, req_id) -> (reply_type, reply_payload) or None
    send(peer, msg_type, payload)                reliable, blocks until acknowledged -> True/False
    send_unreliable(peer, msg_type, payload)     one datagram, no ACK (heartbeats)
    request(peer, msg_type, payload, timeout)    -> (reply_type, reply_payload) or None on timeout

and it is built ONLY on Member 1's packet format (packet.py: 40-byte header, message
types, FLAG_NEEDS_ACK, 1200-byte datagrams) and Member 1's reliability scheme:
sequence numbers, cumulative ACK + 32-bit selective-ACK bitmap, sliding window,
timeout retransmission, duplicate detection, out-of-order buffering, fragmentation.

How a message travels
---------------------
* One application message = one logical STREAM (header Stream ID). Its fragments are
  numbered 1..N in the header Sequence Number, so a lost fragment of one message never
  blocks another message (no head-of-line blocking between messages).
* Header Message Type = the real application type (6 request, 7 data, 10 not-found ...).
* Header Sender ID = our 8-byte peer id (int of the 16-hex string, Member 3's ids.py).
* Payload of every fragment = 7-byte fragment info  "!BIH"  (kind, req_id, total_fragments)
  followed by up to 1153 bytes of message data.  kind: 0 plain, 1 request, 2 reply.
  A 64 KB chunk reply (65,548 bytes) therefore needs 57 fragments.
* The receiver acknowledges every fragment: ACK packet (type 5, seq 0) with
  ack_num = next fragment it expects and a bitmap of later fragments already held.
"""
import hashlib
import hmac
import itertools
import queue
import random
import socket
import struct
import threading
import time
from concurrent.futures import ThreadPoolExecutor

from packet import (ACK, FLAG_NEEDS_ACK, MAX_PAYLOAD_SIZE, decode_packet,
                    encode_packet)

META = struct.Struct("!BIH")                 # kind, req_id, total fragments
FRAG_DATA = MAX_PAYLOAD_SIZE - META.size     # 1153 bytes of message data per datagram
KIND_PLAIN, KIND_REQUEST, KIND_REPLY = 0, 1, 2
MAX_FRAGMENTS = 8192                         # about 9 MB per message, protects memory


TAG_LEN = 16                                 # bytes of HMAC-SHA256 tag appended to every datagram


class UdpTransport:
    def __init__(self, my_id, host="0.0.0.0", port=0, window=16, rto=0.25,
                 max_retries=12, send_deadline=8.0, loss=0.0, workers=32, send_delay=0.0, key=None):
        self.my_id = my_id.lower()
        self._my_int = int(self.my_id, 16)
        self.window, self.rto, self.max_retries = window, rto, max_retries
        self.send_deadline = send_deadline
        self.loss = loss                       # simulated packet loss (testing / experiments)
        self.send_delay = send_delay           # seconds to wait before each data packet (slow-motion demo)
        self.addr_lookup = None                # optional: peer_id -> (ip, port), e.g. peer table
        self.session = random.getrandbits(32) or 1
        self.key = key.encode() if isinstance(key, str) else key   # shared group key (None = no authentication)
        self.rejected = 0                      # datagrams dropped because of a bad or missing tag

        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 8 * 1024 * 1024)
        except OSError:
            pass
        if hasattr(socket, "SIO_UDP_CONNRESET"):          # Windows: ignore "port unreachable"
            try:
                self.sock.ioctl(socket.SIO_UDP_CONNRESET, False)
            except (OSError, ValueError):
                pass
        self.sock.bind((host, port))
        self.sock.settimeout(0.5)
        self.port = self.sock.getsockname()[1]

        self._handler = None
        self._book = {}                        # peer id -> (ip, port)
        self._streams = itertools.count(1)
        self._req_ids = itertools.count(1)
        self._lock = threading.Lock()
        self._acks = {}                        # (peer, session, stream) -> Queue of (ack_num, bitmap)
        self._pending = {}                     # req_id -> (peer, Queue)
        self._rx = {}                          # (peer, session, stream) -> reassembly state
        self._rx_lock = threading.Lock()
        self._pool = ThreadPoolExecutor(max_workers=workers)
        self._closed = False
        self._threads = []
        self.stats = {"sent": 0, "dropped_sim": 0, "retransmits": 0}

    # ---------------- contract ----------------
    def on_message(self, handler):
        self._handler = handler

    def start(self):
        for fn in (self._recv_loop, self._gc_loop):
            t = threading.Thread(target=fn, daemon=True)
            t.start()
            self._threads.append(t)
        return self

    def add_peer(self, peer_id, addr):
        self._book[peer_id.lower()] = (addr[0], int(addr[1]))

    def send(self, peer, msg_type, payload):
        return self._send_message(peer, msg_type, KIND_PLAIN, 0, bytes(payload),
                                  time.monotonic() + self.send_deadline)

    def send_unreliable(self, peer, msg_type, payload):
        payload = bytes(payload)
        if len(payload) > FRAG_DATA:
            return self.send(peer, msg_type, payload)
        return self._send_message(peer, msg_type, KIND_PLAIN, 0, payload, 0, reliable=False)

    def request(self, peer, msg_type, payload, timeout=2.0):
        deadline = time.monotonic() + timeout
        with self._lock:
            req_id = next(self._req_ids) & 0xFFFFFFFF or 1
            q = queue.Queue()
            self._pending[req_id] = (peer, q)
        try:
            if not self._send_message(peer, msg_type, KIND_REQUEST, req_id, bytes(payload), deadline):
                return None
            left = deadline - time.monotonic()
            if left <= 0:
                return None
            return q.get(timeout=left)
        except queue.Empty:
            return None
        finally:
            with self._lock:
                self._pending.pop(req_id, None)

    def close(self):
        """Stops everything without telling anyone (looks like a crash to the others)."""
        self._closed = True
        try:
            self.sock.close()
        except OSError:
            pass
        self._pool.shutdown(wait=False, cancel_futures=True)

    # ---------------- low level ----------------
    def _lookup(self, peer):
        addr = self._book.get(peer)
        if addr is None and self.addr_lookup:
            a = self.addr_lookup(peer)
            if a:
                addr = (a[0], int(a[1]))
        return addr

    def _raw_send(self, data, addr):
        if self.loss and random.random() < self.loss:
            self.stats["dropped_sim"] += 1
            return
        if self.key:
            data = data + hmac.new(self.key, data, hashlib.sha256).digest()[:TAG_LEN]
        try:
            self.sock.sendto(data, addr)
            self.stats["sent"] += 1
        except OSError:
            pass

    def _send_ack(self, addr, pkt, expected, bitmap):
        self._raw_send(encode_packet(
            msg_type=ACK, flags=0, sender_id=self._my_int, session_id=pkt["session_id"],
            stream_id=pkt["stream_id"], seq_num=0, ack_num=expected, ack_bitmap=bitmap,
            payload=b""), addr)

    # ---------------- sending a message ----------------
    def _send_message(self, peer, msg_type, kind, req_id, payload, deadline, reliable=True):
        addr = self._lookup(peer)
        if addr is None or self._closed:
            return False
        frags = [payload[i:i + FRAG_DATA] for i in range(0, len(payload), FRAG_DATA)] or [b""]
        total = len(frags)
        if total > MAX_FRAGMENTS:
            raise ValueError("message too large")
        with self._lock:
            stream = next(self._streams) & 0xFFFFFFFF or 1
        packets = {
            i: encode_packet(msg_type=msg_type, flags=FLAG_NEEDS_ACK if reliable else 0,
                             sender_id=self._my_int, session_id=self.session, stream_id=stream,
                             seq_num=i, ack_num=0, ack_bitmap=0,
                             payload=META.pack(kind, req_id, total) + f)
            for i, f in enumerate(frags, 1)}
        if not reliable:
            self._raw_send(packets[1], addr)
            return True

        q = queue.Queue()
        key = (peer, self.session, stream)
        self._acks[key] = q
        try:
            base, next_seq = 1, 1
            pending, acked = {}, set()
            while base <= total:
                while next_seq <= total and next_seq < base + self.window:     # fill the window
                    if self.send_delay:
                        time.sleep(self.send_delay)
                    self._raw_send(packets[next_seq], addr)
                    pending[next_seq] = [time.monotonic(), 0]
                    next_seq += 1
                now = time.monotonic()
                if now >= deadline or self._closed:
                    return False
                due = min(t + self.rto for t, _ in pending.values())
                try:
                    ack_num, bitmap = q.get(timeout=max(0.001, min(due, deadline) - now))
                except queue.Empty:
                    pass
                else:
                    if base <= ack_num <= next_seq and 0 <= bitmap <= 0xFFFFFFFF:
                        for s in [s for s in pending if s < ack_num]:           # cumulative ACK
                            acked.add(s)
                            del pending[s]
                        for bit in range(32):                                  # selective ACK
                            if bitmap >> bit & 1:
                                s = ack_num + bit + 1
                                if s in pending:
                                    acked.add(s)
                                    del pending[s]
                        while base in acked:
                            base += 1
                now = time.monotonic()
                for s, item in list(pending.items()):                          # retransmit
                    if now - item[0] >= self.rto:
                        if item[1] >= self.max_retries:
                            return False
                        item[1] += 1
                        self.stats["retransmits"] += 1
                        self._raw_send(packets[s], addr)
                        item[0] = time.monotonic()
            return True
        finally:
            self._acks.pop(key, None)

    # ---------------- receiving ----------------
    def _recv_loop(self):
        while not self._closed:
            try:
                data, addr = self.sock.recvfrom(65535)
            except socket.timeout:
                continue
            except OSError:
                if self._closed:
                    return
                continue
            if self.key:
                data, tag = data[:-TAG_LEN], data[-TAG_LEN:]
                good = hmac.new(self.key, data, hashlib.sha256).digest()[:TAG_LEN]
                if len(data) < 1 or not hmac.compare_digest(tag, good):
                    self.rejected += 1
                    continue
            try:
                pkt = decode_packet(data)
            except (ValueError, TypeError):
                continue
            sender = f"{pkt['sender_id']:016x}"
            if sender == self.my_id:
                continue
            self._book[sender] = addr                       # learn where this peer lives
            if pkt["type"] == ACK and pkt["seq_num"] == 0:
                q = self._acks.get((sender, pkt["session_id"], pkt["stream_id"]))
                if q is not None:
                    q.put((pkt["ack_num"], pkt["ack_bitmap"]))
            else:
                self._on_data(sender, pkt, addr)

    def _on_data(self, sender, pkt, addr):
        body = pkt["payload"]
        if len(body) < META.size:
            return
        kind, req_id, total = META.unpack(body[:META.size])
        seq = pkt["seq_num"]
        if kind > KIND_REPLY or not 1 <= total <= MAX_FRAGMENTS or not 1 <= seq <= total:
            return
        key = (sender, pkt["session_id"], pkt["stream_id"])
        message = None
        with self._rx_lock:
            st = self._rx.get(key)
            if st is None:
                st = self._rx[key] = {"total": total, "frags": {}, "done": False,
                                      "kind": kind, "req_id": req_id, "type": pkt["type"]}
            elif st["total"] != total:
                return
            st["t"] = time.monotonic()
            if not st["done"]:
                st["frags"].setdefault(seq, body[META.size:])        # duplicates are ignored
                if len(st["frags"]) == total:
                    st["done"] = True
                    message = b"".join(st["frags"][i] for i in range(1, total + 1))
                    st["frags"] = {}
            if st["done"]:
                expected, bitmap = total + 1, 0
            else:
                expected = 1
                while expected in st["frags"]:
                    expected += 1
                bitmap = 0
                for s in st["frags"]:
                    if 0 <= s - expected - 1 < 32:
                        bitmap |= 1 << (s - expected - 1)
        if pkt["flags"] & FLAG_NEEDS_ACK:
            self._send_ack(addr, pkt, expected, bitmap)
        if message is not None:
            try:
                self._pool.submit(self._deliver, sender, st["type"], st["kind"], st["req_id"], message)
            except RuntimeError:
                pass

    def _deliver(self, sender, msg_type, kind, req_id, data):
        if kind == KIND_REPLY:
            with self._lock:
                entry = self._pending.get(req_id)
            if entry and entry[0] == sender:
                entry[1].put((msg_type, data))
            return
        if self._handler is None:
            return
        try:
            reply = self._handler(sender, msg_type, data, req_id if kind == KIND_REQUEST else 0)
        except Exception as e:
            print(f"[transport] handler error: {e!r}")
            return
        if kind == KIND_REQUEST and reply is not None:
            rtype, rpayload = reply
            self._send_message(sender, rtype, KIND_REPLY, req_id, bytes(rpayload or b""),
                               time.monotonic() + self.send_deadline)

    def _gc_loop(self):
        while not self._closed:
            time.sleep(5)
            now = time.monotonic()
            with self._rx_lock:
                for k in [k for k, st in self._rx.items()
                          if now - st["t"] > (30 if st["done"] else 60)]:
                    del self._rx[k]