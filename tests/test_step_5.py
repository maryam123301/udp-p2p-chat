import os
import tempfile
import unittest

from download.api import download_file
from download.errors import ChunkUnavailable, IntegrityError
from download.reassembler import assemble, safe_filename, save_file
from tests.test_step_4 import SlowTransport
from tests.test_steps_1_3 import PEERS, make_file, owners


def read(path):
    with open(path, "rb") as f:
        return f.read()


class Tests(unittest.TestCase):
    def test_assemble_ok(self):
        data, chunks, m = make_file()
        self.assertEqual(assemble(m, dict(enumerate(chunks))), data)

    def test_assemble_missing_chunk(self):
        data, chunks, m = make_file()
        d = dict(enumerate(chunks)); del d[2]
        with self.assertRaises(IntegrityError):
            assemble(m, d)

    def test_assemble_tampered_chunk(self):
        data, chunks, m = make_file()
        d = dict(enumerate(chunks)); d[1] = b"\x00" + d[1][1:]
        with self.assertRaises(IntegrityError):
            assemble(m, d)

    def test_assemble_wrong_length(self):
        data, chunks, m = make_file()
        d = dict(enumerate(chunks)); d[0] = d[0] + b"x"
        with self.assertRaises(IntegrityError):
            assemble(m, d)

    def test_safe_filename(self):
        self.assertEqual(safe_filename("../../etc/passwd"), "passwd")
        self.assertEqual(safe_filename("C:\\x\\..\\evil.exe"), "evil.exe")
        self.assertEqual(safe_filename(""), "downloaded.bin")
        self.assertEqual(safe_filename("a:b?.txt"), "a_b_.txt")
        self.assertEqual(safe_filename("NUL.txt"), "_NUL.txt")
        self.assertEqual(safe_filename("..\\..\\x.bin"), "x.bin")

    def test_save_never_overwrites(self):
        data, chunks, m = make_file()
        with tempfile.TemporaryDirectory() as tmp:
            p1 = save_file(m, dict(enumerate(chunks)), tmp)
            p2 = save_file(m, dict(enumerate(chunks)), tmp)
            self.assertNotEqual(p1, p2)
            self.assertEqual(read(p1), data)
            self.assertEqual(read(p2), data)
            self.assertFalse([f for f in os.listdir(tmp) if f.endswith(".part")])

    def test_download_file_end_to_end_with_dead_source(self):
        data, chunks, m = make_file(n_chunks=24)
        t = SlowTransport(chunks, delay=0.002, die_after={PEERS[1]: 0})
        with tempfile.TemporaryDirectory() as tmp:
            rep = download_file(t, m, PEERS, owners, tmp)
            self.assertEqual(read(rep.path), data)
            self.assertIn(PEERS[1], rep.downloader.sched.dead_peers())

    def test_download_file_accepts_manifest_dict(self):
        data, chunks, m = make_file(n_chunks=4)
        md = {"file_id": m.file_id, "name": m.name, "size": m.size, "chunk_size": m.chunk_size,
              "num_chunks": m.num_chunks, "hashes": list(m.hashes)}
        with tempfile.TemporaryDirectory() as tmp:
            rep = download_file(SlowTransport(chunks), md, PEERS, owners, tmp)
            self.assertEqual(read(rep.path), data)

    def test_download_file_unrecoverable_saves_nothing(self):
        data, chunks, m = make_file()
        t = SlowTransport(chunks, {PEERS[0]: "dead", PEERS[1]: "dead"})
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaises(ChunkUnavailable):
                download_file(t, m, PEERS, owners, tmp)
            self.assertEqual(os.listdir(tmp), [])


if __name__ == "__main__":
    unittest.main()