import os
import tempfile
import threading
import unittest

from download.service import AmbiguousFile, DownloadService, FileNotFound
from tests.test_step_4 import SlowTransport
from tests.test_steps_1_3 import PEERS, make_file, owners


def md(m):
    return {"file_id": m.file_id, "name": m.name, "size": m.size, "chunk_size": m.chunk_size,
            "num_chunks": m.num_chunks, "hashes": list(m.hashes)}


def read(path):
    with open(path, "rb") as f:
        return f.read()


def make_service(tmp, transport, manifests, my_id=PEERS[0], **kw):
    return DownloadService(transport.request, lambda: list(PEERS), lambda: manifests,
                           owners, my_id, tmp, **kw)


class Tests(unittest.TestCase):
    def test_list_and_download_by_name(self):
        data, chunks, m = make_file(n_chunks=6)
        with tempfile.TemporaryDirectory() as tmp:
            svc = make_service(tmp, SlowTransport(chunks), {m.file_id: md(m)})
            self.assertEqual([f.name for f in svc.list_files()], ["f.bin"])
            rep = svc.download("F.BIN")
            self.assertEqual(read(rep.path), data)

    def test_find_by_id_prefix_and_list_form(self):
        data, chunks, m = make_file(n_chunks=4)
        with tempfile.TemporaryDirectory() as tmp:
            svc = make_service(tmp, SlowTransport(chunks), [md(m)])
            self.assertEqual(svc.find(m.file_id[:6]).file_id, m.file_id)
            self.assertEqual(svc.find(m.file_id).name, "f.bin")

    def test_unknown_and_ambiguous(self):
        data, chunks, m = make_file(n_chunks=4)
        a, b = md(m), dict(md(m), file_id="b" * 16, name="f2.bin")
        with tempfile.TemporaryDirectory() as tmp:
            svc = make_service(tmp, SlowTransport(chunks), [a, b])
            with self.assertRaises(FileNotFound):
                svc.find("nothing")
            with self.assertRaises(AmbiguousFile):
                svc.find("f")
            self.assertEqual(svc.find("f2").file_id, "b" * 16)

    def test_broken_manifest_is_skipped(self):
        data, chunks, m = make_file(n_chunks=4)
        with tempfile.TemporaryDirectory() as tmp:
            svc = make_service(tmp, SlowTransport(chunks), [{"file_id": "zz"}, md(m)])
            self.assertEqual(len(svc.list_files()), 1)

    def test_never_asks_itself(self):
        data, chunks, m = make_file(n_chunks=12)
        t = SlowTransport(chunks)
        with tempfile.TemporaryDirectory() as tmp:
            rep = make_service(tmp, t, [md(m)]).download("f.bin")
            self.assertEqual(read(rep.path), data)
        self.assertNotIn(PEERS[0], t.counts)

    def test_peer_id_conversion(self):
        data, chunks, m = make_file(n_chunks=4)
        seen = []
        inner = SlowTransport(chunks)

        def req(peer, mt, payload, timeout):
            seen.append(type(peer))
            return inner.request(format(peer, "016x"), mt, payload, timeout)

        with tempfile.TemporaryDirectory() as tmp:
            svc = DownloadService(req, lambda: list(PEERS), lambda: [md(m)], owners, PEERS[0], tmp,
                                  peer_to_wire=lambda p: int(p, 16))
            self.assertEqual(read(svc.download("f.bin").path), data)
        self.assertEqual(set(seen), {int})

    def test_peer_update_during_download(self):
        data, chunks, m = make_file(n_chunks=24)
        with tempfile.TemporaryDirectory() as tmp:
            svc = make_service(tmp, SlowTransport(chunks, delay=0.02), [md(m)])
            threading.Timer(0.05, svc.on_peers_changed, [PEERS]).start()
            self.assertEqual(read(svc.download("f.bin").path), data)
            svc.on_peers_changed(PEERS)   # no active download: harmless

    def test_attach_registers_both_callbacks(self):
        data, chunks, m = make_file(n_chunks=4)
        got = []
        with tempfile.TemporaryDirectory() as tmp:
            svc = make_service(tmp, SlowTransport(chunks), [md(m)])
            svc.attach(lambda cb: got.append(("joined", cb)), lambda cb: got.append(("left", cb)))
        self.assertEqual([g[0] for g in got], ["joined", "left"])
        self.assertTrue(all(g[1] == svc.on_peers_changed for g in got))

    def test_commands(self):
        data, chunks, m = make_file(n_chunks=4)
        with tempfile.TemporaryDirectory() as tmp:
            svc = make_service(tmp, SlowTransport(chunks), [md(m)])
            self.assertIsNone(svc.handle_command("hello everyone"))
            self.assertIn("f.bin", svc.handle_command("/files"))
            self.assertEqual(svc.handle_command("/dlstats"), "No download yet.")
            self.assertIn("Usage", svc.handle_command("/download"))
            self.assertIn("not", svc.handle_command("/download nothing").lower())
            out = svc.handle_command("/download f.bin")
            self.assertTrue(out.startswith("Saved"))
            self.assertIn("sources", svc.handle_command("/dlstats"))
            self.assertEqual(os.listdir(tmp), ["f.bin"])

    def test_failed_download_reports_and_saves_nothing(self):
        data, chunks, m = make_file(n_chunks=6)
        t = SlowTransport(chunks, {PEERS[1]: "dead", PEERS[2]: "dead"})
        with tempfile.TemporaryDirectory() as tmp:
            svc = make_service(tmp, t, [md(m)], timeout=0.05)
            out = svc.handle_command("/download f.bin")
            self.assertTrue(out.startswith("Download failed"))
            self.assertEqual(os.listdir(tmp), [])


if __name__ == "__main__":
    unittest.main()