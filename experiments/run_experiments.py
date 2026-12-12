"""Run both report experiments and write CSV files.

    python -m experiments.run_experiments            # full run (about 30 s)
    python -m experiments.run_experiments --quick    # tiny run for a smoke test
"""
import argparse
import threading
import time

from download.downloader import ParallelDownloader
from download.metrics import recovery_metrics, summarize, write_csv
from experiments.sim import SimNet, make_file, make_owners, make_peers


def exp_sources(n_chunks, latency, repeats, max_sources=6):
    """Graph: download time vs number of sources."""
    data, chunks, m = make_file(n_chunks)
    rows = []
    for n in range(1, max_sources + 1):
        for r in range(repeats):
            peers = make_peers(n)
            # 2 requests per peer at a time (MAX_PER_PEER), so give each source its 2 workers
            d = ParallelDownloader(SimNet(chunks, latency), m, peers, make_owners(n), max_workers=2 * n)
            got = d.download()
            assert b"".join(got[i] for i in range(m.num_chunks)) == data
            row = {"sources": n, "run": r}
            row.update(summarize(d.stats, m))
            rows.append(row)
    return rows


def exp_recovery(n_chunks, latency, timeout, kill_at, repeats, n_sources=4):
    """Graph: recovery time after a source is killed mid-download."""
    data, chunks, m = make_file(n_chunks)
    rows = []
    for r in range(repeats):
        peers = make_peers(n_sources)
        net = SimNet(chunks, latency)
        d = ParallelDownloader(net, m, peers, make_owners(n_sources), timeout=timeout)
        victim = peers[1]
        threading.Timer(kill_at, net.kill, [victim]).start()
        got = d.download()
        assert b"".join(got[i] for i in range(m.num_chunks)) == data
        row = {"run": r, "sources": n_sources, "timeout_s": timeout}
        row.update(summarize(d.stats, m))
        if victim in net.kill_time:
            row.update(recovery_metrics(d.stats, net.kill_time[victim], victim))
        else:
            row.update({"detect_s": None, "finish_after_kill_s": None})  # finished before the kill
        rows.append(row)
    return rows


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--quick", action="store_true")
    ap.add_argument("--out", default="results")
    a = ap.parse_args()
    if a.quick:
        n_chunks, repeats, latency, timeout, kill_at = 8, 1, 0.01, 0.1, 0.005
    else:
        n_chunks, repeats, latency, timeout, kill_at = 40, 3, 0.05, 0.5, 0.08
    rows = exp_sources(n_chunks, latency, repeats)
    write_csv(f"{a.out}/download_time_vs_sources.csv", rows)
    rows2 = exp_recovery(n_chunks, latency, timeout, kill_at, repeats)
    write_csv(f"{a.out}/recovery_after_kill.csv", rows2)
    print("wrote", f"{a.out}/download_time_vs_sources.csv", "and", f"{a.out}/recovery_after_kill.csv")


if __name__ == "__main__":
    main()