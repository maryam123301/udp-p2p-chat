import os
import tempfile
import unittest

from download.metrics import recovery_metrics, summarize, write_csv
from download.types import DownloadStats
from experiments.run_experiments import exp_recovery, exp_sources
from experiments.sim import make_file


class Tests(unittest.TestCase):
    def test_summarize(self):
        _, _, m = make_file(4)
        s = DownloadStats()
        s.started, s.finished = 10.0, 12.0
        s.chunks_ok = 4
        s.bytes_by_peer = {"a": 1, "b": 2}
        row = summarize(s, m)
        self.assertEqual(row["elapsed_s"], 2.0)
        self.assertEqual(row["sources_used"], 2)
        self.assertEqual(row["size_mb"], 0.25)
        self.assertEqual(row["throughput_mb_s"], 0.125)

    def test_recovery_metrics(self):
        s = DownloadStats()
        s.finished = 20.0
        s.dead_peers = [(15.0, "p1")]
        r = recovery_metrics(s, 12.0, "p1")
        self.assertEqual(r["detect_s"], 3.0)
        self.assertEqual(r["finish_after_kill_s"], 8.0)
        self.assertIsNone(recovery_metrics(s, 12.0, "other")["detect_s"])

    def test_write_csv(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = os.path.join(tmp, "sub", "x.csv")
            write_csv(p, [{"a": 1, "b": 2}, {"a": 3, "b": 4}])
            with open(p) as f:
                self.assertEqual(f.read().split(), ["a,b", "1,2", "3,4"])
        with self.assertRaises(ValueError):
            write_csv("nope.csv", [])

    def test_more_sources_is_faster(self):
        rows = exp_sources(n_chunks=16, latency=0.03, repeats=1, max_sources=4)
        t = {r["sources"]: r["elapsed_s"] for r in rows}
        self.assertLess(t[4], t[1] * 0.8)

    def test_recovery_experiment_finishes_and_detects_kill(self):
        rows = exp_recovery(n_chunks=24, latency=0.05, timeout=0.1, kill_at=0.05, repeats=1)
        r = rows[0]
        self.assertEqual(r["chunks_ok"], 24)
        self.assertIsNotNone(r["finish_after_kill_s"])
        self.assertGreater(r["finish_after_kill_s"], 0)


if __name__ == "__main__":
    unittest.main()