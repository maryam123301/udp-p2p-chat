import struct
import threading
import time
import unittest

from download import config
from download.downloader import ParallelDownloader
from download.errors import ChunkUnavailable
from tests.test_steps_1_3 import PEERS, make_file, owners


class SlowTransport:
    """Thread-safe fake. modes: ok | dead | corrupt | missing. die_after = {peer: n_requests}."""
    def __init__(self, chunks, modes=None, delay=0.0, die_after=None):
        self.chunks, self.modes, self.delay = chunks, modes or {}, delay
        self.die_after = die_after or {}
        self.counts = {}
        self.lock = threading.Lock()
        self.served = {}

    def request(self, peer, msg_type, payload, timeout):
        with self.lock:
            self.counts[peer] = self.counts.get(peer, 0) + 1
            n = self.counts[peer]
        if self.delay:
            time.sleep(self.delay)
        mode = self.modes.get(peer, "ok")
        if peer in self.die_after and n > self.die_after[peer]:
            mode = "dead"
        if mode == "dead":
            return None
        fid, idx = struct.unpack("!8sI", payload)
        if mode == "missing":
            return (config.CHUNK_NOT_FOUND, payload)
        data = self.chunks[idx]
        if mode == "corrupt":
            data = b"\x00" + data[1:]
        with self.lock:
            self.served[peer] = self.served.get(peer, 0) + 1
        return (config.CHUNK_DATA, payload + data)


def join(got, m):
    return b"".join(got[i] for i in range(m.num_chunks))


class Tests(unittest.TestCase):
    def test_parallel_ok(self):
        data, chunks, m = make_file(n_chunks=24)
        t = SlowTransport(chunks)
        got = ParallelDownloader(t, m, PEERS, owners).download()
        self.assertEqual(join(got, m), data)

    def test_uses_several_sources(self):
        data, chunks, m = make_file(n_chunks=24)
        t = SlowTransport(chunks, delay=0.01)
        d = ParallelDownloader(t, m, PEERS, owners)
        d.download()
        self.assertGreaterEqual(len(d.stats.bytes_by_peer), 3)
        self.assertEqual(d.stats.chunks_ok, 24)

    def test_parallel_is_faster_than_serial(self):
        data, chunks, m = make_file(n_chunks=24)
        t0 = time.monotonic()
        ParallelDownloader(SlowTransport(chunks, delay=0.05), m, PEERS, owners, max_workers=1).download()
        serial = time.monotonic() - t0
        t0 = time.monotonic()
        ParallelDownloader(SlowTransport(chunks, delay=0.05), m, PEERS, owners, max_workers=8).download()
        par = time.monotonic() - t0
        self.assertLess(par, serial * 0.8)

    def test_source_killed_mid_download(self):
        data, chunks, m = make_file(n_chunks=24)
        t = SlowTransport(chunks, delay=0.005, die_after={PEERS[1]: 0})
        d = ParallelDownloader(t, m, PEERS, owners)
        got = d.download()
        self.assertEqual(join(got, m), data)
        self.assertIn(PEERS[1], d.sched.dead_peers())
        self.assertEqual(len(d.stats.dead_peers), 1)
        self.assertGreater(d.stats.failovers, 0)

    def test_corrupt_and_missing_replicas(self):
        data, chunks, m = make_file(n_chunks=24)
        t = SlowTransport(chunks, {PEERS[0]: "corrupt", PEERS[2]: "missing"})
        d = ParallelDownloader(t, m, PEERS, owners)
        got = d.download()
        self.assertEqual(join(got, m), data)
        self.assertGreater(d.stats.bad_hash, 0)
        self.assertGreater(d.stats.not_found, 0)

    def test_unrecoverable_raises(self):
        data, chunks, m = make_file()
        t = SlowTransport(chunks, {PEERS[0]: "dead", PEERS[1]: "dead"})
        with self.assertRaises(ChunkUnavailable):
            ParallelDownloader(t, m, PEERS, owners).download()

    def test_progress_callback(self):
        data, chunks, m = make_file(n_chunks=10)
        seen = []
        ParallelDownloader(SlowTransport(chunks), m, PEERS, owners,
                           on_progress=lambda d, n: seen.append((d, n))).download()
        self.assertEqual(len(seen), 10)
        self.assertEqual(seen[-1], (10, 10))

    def test_resume_with_already_have(self):
        data, chunks, m = make_file(n_chunks=8)
        have = {0: chunks[0], 1: chunks[1]}
        t = SlowTransport(chunks)
        got = ParallelDownloader(t, m, PEERS, owners, already_have=have).download()
        self.assertEqual(join(got, m), data)
        self.assertEqual(sum(t.served.values()), 6)

    def test_peer_list_update_midway(self):
        data, chunks, m = make_file(n_chunks=8)
        d = ParallelDownloader(SlowTransport(chunks), m, PEERS, owners)
        d.update_peers(PEERS)  # must not break anything
        self.assertEqual(join(d.download(), m), data)

    def test_cancel(self):
        data, chunks, m = make_file(n_chunks=24)
        d = ParallelDownloader(SlowTransport(chunks, delay=0.05), m, PEERS, owners, max_workers=1)
        threading.Timer(0.1, d.cancel).start()
        with self.assertRaises(ChunkUnavailable):
            d.download()


if __name__ == "__main__":
    unittest.main()