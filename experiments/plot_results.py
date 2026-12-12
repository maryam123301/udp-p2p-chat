"""Make the two report graphs from the CSV files.   pip install matplotlib

    python -m experiments.plot_results
"""
import csv
import sys
from collections import defaultdict


def read(path):
    with open(path, newline="") as f:
        return list(csv.DictReader(f))


def main(folder="results"):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    rows = read(f"{folder}/download_time_vs_sources.csv")
    by = defaultdict(list)
    for r in rows:
        by[int(r["sources"])].append(float(r["elapsed_s"]))
    xs = sorted(by)
    ys = [sum(by[x]) / len(by[x]) for x in xs]
    plt.figure(figsize=(6, 4))
    plt.plot(xs, ys, marker="o")
    plt.xlabel("Number of source peers")
    plt.ylabel("Download time (s)")
    plt.title("Download time vs. number of sources")
    plt.grid(True, alpha=0.3)
    plt.tight_layout()
    plt.savefig(f"{folder}/download_time_vs_sources.png", dpi=150)
    plt.close()

    rows = read(f"{folder}/recovery_after_kill.csv")
    runs = [r for r in rows if r["finish_after_kill_s"] not in ("", None)]
    if runs:
        labels = [f"run {r['run']}" for r in runs]
        detect = [float(r["detect_s"] or 0) for r in runs]
        finish = [float(r["finish_after_kill_s"]) for r in runs]
        plt.figure(figsize=(6, 4))
        w = 0.35
        idx = range(len(runs))
        plt.bar([i - w / 2 for i in idx], detect, w, label="Detect dead peer")
        plt.bar([i + w / 2 for i in idx], finish, w, label="Download finished")
        plt.xticks(list(idx), labels)
        plt.ylabel("Seconds after the kill")
        plt.title("Recovery after a source is killed")
        plt.legend()
        plt.tight_layout()
        plt.savefig(f"{folder}/recovery_after_kill.png", dpi=150)
        plt.close()
    print("graphs saved in", folder)


if __name__ == "__main__":
    main(*sys.argv[1:2])