import hashlib
import struct
import unittest

from download import config
from download.chunk_fetcher import fetch_chunk
from download.errors import ManifestError
from download.scheduler import ChunkScheduler
from download.types import FetchStatus, Manifest

CS = 64 * 1024
FID = "a3f91c0d22b8e714"


def make_file(n_chunks=6, tail=1000):
    data = b"".join(bytes([i + 1]) * CS for i in range(n_chunks - 1)) + b"\xee" * tail
    chunks = [data[i:i + CS] for i in range(0, len(data), CS)]
    m = Manifest.from_dict({
        "file_id": FID, "name": "f.bin", "size": len(data), "chunk_size": CS,
        "num_chunks": len(chunks),
        "hashes": [hashlib.sha256(c).hexdigest() for c in chunks]})
    return data, chunks, m


PEERS = ["00000000000000a1", "00000000000000a2", "00000000000000a3", "00000000000000a4"]


def owners(fid, idx, peers):
    return [peers[idx % len(peers)], peers[(idx + 1) % len(peers)]]


class FakeTransport:
    """mode per peer: ok | dead | corrupt | missing"""
    def __init__(self, chunks, modes):
        self.chunks, self.modes = chunks, modes

    def request(self, peer, msg_type, payload, timeout):
        mode = self.modes.get(peer, "ok")
        if mode == "dead":
            return None
        fid, idx = struct.unpack("!8sI", payload)
        if mode == "missing":
            return (config.CHUNK_NOT_FOUND, payload)
        data = self.chunks[idx]
        if mode == "corrupt":
            data = b"\x00" + data[1:]
        return (config.CHUNK_DATA, payload + data)


def run(modes, my_id=None):
    data, chunks, m = make_file()
    sched = ChunkScheduler(m, PEERS, owners, my_id=my_id)
    t = FakeTransport(chunks, modes)
    got = {}
    for _ in range(500):
        task = sched.next_task()
        if task is None:
            if sched.is_finished():
                break
            continue
        idx, peer = task
        r = fetch_chunk(t, peer, m, idx)
        sched.report(idx, peer, r.status)
        if r.status is FetchStatus.OK:
            got[idx] = r.data
    return data, got, sched, m


class Tests(unittest.TestCase):
    def test_manifest_validation(self):
        with self.assertRaises(ManifestError):
            Manifest.from_dict({"file_id": "xyz"})
        _, _, m = make_file()
        self.assertEqual(m.chunk_len(m.num_chunks - 1), 1000)

    def test_all_ok(self):
        data, got, s, m = run({})
        self.assertTrue(s.is_complete())
        self.assertEqual(b"".join(got[i] for i in range(m.num_chunks)), data)

    def test_one_peer_dead(self):
        data, got, s, m = run({PEERS[1]: "dead"})
        self.assertTrue(s.is_complete())
        self.assertEqual(b"".join(got[i] for i in range(m.num_chunks)), data)

    def test_dead_peer_detection(self):
        _, _, m = make_file()
        s = ChunkScheduler(m, PEERS, owners)
        self.assertFalse(s.report(0, PEERS[1], FetchStatus.TIMEOUT))
        self.assertFalse(s.report(1, PEERS[1], FetchStatus.TIMEOUT))
        self.assertTrue(s.report(2, PEERS[1], FetchStatus.TIMEOUT))  # 3rd strike
        self.assertIn(PEERS[1], s.dead_peers())
        # a dead peer is never chosen again
        for _ in range(4):
            task = s.next_task()
            if task:
                self.assertNotEqual(task[1], PEERS[1])

    def test_corrupt_and_missing(self):
        data, got, s, m = run({PEERS[0]: "corrupt", PEERS[2]: "missing"})
        self.assertTrue(s.is_complete())
        self.assertEqual(b"".join(got[i] for i in range(m.num_chunks)), data)

    def test_unrecoverable(self):
        data, got, s, m = run({PEERS[0]: "dead", PEERS[1]: "dead"})
        self.assertFalse(s.is_complete())
        self.assertTrue(s.failed_chunks())

    def test_wrong_chunk_reply_rejected(self):
        data, chunks, m = make_file()

        class Liar(FakeTransport):
            def request(self, peer, mt, payload, timeout):
                fid, idx = struct.unpack("!8sI", payload)
                return (config.CHUNK_DATA, struct.pack("!8sI", fid, idx + 1) + chunks[idx])

        r = fetch_chunk(Liar(chunks, {}), PEERS[0], m, 0)
        self.assertIs(r.status, FetchStatus.BAD_HASH)


if __name__ == "__main__":
    unittest.main()