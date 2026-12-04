"""Tests for udp_transport.py over real UDP sockets on 127.0.0.1.   python test_udp_transport.py"""
import os
import sys
import threading
import time
import unittest

ROOT = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, ROOT)

from packet import MAX_PACKET_SIZE
from udp_transport import FRAG_DATA, UdpTransport

A, B, C = "000000000000000a", "000000000000000b", "000000000000000c"


def pair(loss=0.0, **kw):
    a = UdpTransport(A, "127.0.0.1", 0, loss=loss, **kw).start()
    b = UdpTransport(B, "127.0.0.1", 0, loss=loss, **kw).start()
    a.add_peer(B, ("127.0.0.1", b.port))
    b.add_peer(A, ("127.0.0.1", a.port))
    return a, b


def echo(sender, msg_type, payload, req_id):
    return (msg_type + 1, b"echo:" + payload) if req_id else None


class Tests(unittest.TestCase):
    def setUp(self):
        self.ts = []

    def tearDown(self):
        for t in self.ts:
            t.close()

    def mk(self, **kw):
        a, b = pair(**kw)
        self.ts += [a, b]
        return a, b

    def test_small_request_reply(self):
        a, b = self.mk()
        b.on_message(echo)
        self.assertEqual(a.request(B, 6, b"hello", 2.0), (7, b"echo:hello"))

    def test_chunk_sized_reply_is_fragmented_and_exact(self):
        a, b = self.mk()
        big = os.urandom(65536 + 12)
        b.on_message(lambda s, t, p, r: (7, big))
        sizes = []
        real = b._raw_send
        b._raw_send = lambda d, ad: (sizes.append(len(d)), real(d, ad))[1]
        reply = a.request(B, 6, b"x" * 12, 3.0)
        self.assertEqual(reply, (7, big))
        self.assertLessEqual(max(sizes), MAX_PACKET_SIZE)
        self.assertEqual(len([s for s in sizes if s > 1000]), 57)     # 57 full fragments, no more

    def test_heavy_loss_still_exact(self):
        a, b = self.mk(loss=0.25)
        big = os.urandom(70000)
        b.on_message(lambda s, t, p, r: (7, big))
        for _ in range(3):
            self.assertEqual(a.request(B, 6, b"q", 15.0), (7, big))
        self.assertGreater(b.stats["dropped_sim"] + a.stats["dropped_sim"], 0)
        self.assertGreater(a.stats["retransmits"] + b.stats["retransmits"], 0)

    def test_handler_runs_once_even_with_retransmissions(self):
        a, b = self.mk(loss=0.3)
        calls = []
        b.on_message(lambda s, t, p, r: calls.append(p) or None)
        for i in range(10):
            self.assertTrue(a.send(B, 4, b"m%d" % i + b"z" * 3000))
        time.sleep(0.5)
        self.assertEqual(sorted(c[:2] for c in calls), sorted(b"m%d" % i for i in range(10)))
        self.assertEqual(len(calls), 10)

    def test_dead_peer_times_out_on_time(self):
        a, b = self.mk()
        b.close()
        t0 = time.monotonic()
        self.assertIsNone(a.request(B, 6, b"x", 1.0))
        self.assertLess(time.monotonic() - t0, 1.6)

    def test_unknown_peer(self):
        a, b = self.mk()
        self.assertIsNone(a.request(C, 6, b"x", 0.5))
        self.assertFalse(a.send(C, 4, b"x"))

    def test_no_reply_when_handler_returns_none(self):
        a, b = self.mk()
        b.on_message(lambda s, t, p, r: None)
        self.assertIsNone(a.request(B, 6, b"x", 0.7))

    def test_unreliable_send_arrives(self):
        a, b = self.mk()
        got = threading.Event()
        b.on_message(lambda s, t, p, r: got.set() or None)
        a.send_unreliable(B, 3, b'{"id":"a"}')
        self.assertTrue(got.wait(1.0))

    def test_sender_id_and_empty_payload(self):
        a, b = self.mk()
        seen = []
        b.on_message(lambda s, t, p, r: seen.append((s, t, p)) or (5, b""))
        self.assertEqual(a.request(B, 9, b"", 2.0), (5, b""))
        self.assertEqual(seen, [(A, 9, b"")])

    def test_parallel_requests_do_not_mix_up(self):
        a, b = self.mk()
        b.on_message(lambda s, t, p, r: (7, p * 2000))
        out = {}

        def go(i):
            out[i] = a.request(B, 6, b"%02d" % i, 5.0)

        ths = [threading.Thread(target=go, args=(i,)) for i in range(12)]
        [t.start() for t in ths]
        [t.join() for t in ths]
        for i in range(12):
            self.assertEqual(out[i], (7, b"%02d" % i * 2000))

    def test_address_learned_from_incoming_packet(self):
        a = UdpTransport(A, "127.0.0.1", 0).start()
        b = UdpTransport(B, "127.0.0.1", 0).start()
        self.ts += [a, b]
        a.add_peer(B, ("127.0.0.1", b.port))          # b does NOT know a
        b.on_message(echo)
        self.assertEqual(a.request(B, 6, b"hi", 2.0)[1], b"echo:hi")
        self.assertIn(A, b._book)                      # learned from the datagram source


if __name__ == "__main__":
    unittest.main(verbosity=2)
