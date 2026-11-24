# experiments.py (Member 2) - produces the graphs and CSV files for the report
# Run from the repo root:  python member2_membership/experiments.py
import csv
import os
import random
import statistics
import threading
import time

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

from fake_net import FakeNetwork, FakeTransport
from router import MessageRouter
from peer_table import PeerTable
from membership import Membership
from chat import Chat

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "results")
os.makedirs(OUT, exist_ok=True)

HB, TIMEOUT = 0.5, 2.0          # heartbeat interval / crash timeout (seconds)
REPS = 3


class ReliableLossyTransport(FakeTransport):
    """Stands in for Member 1's reliable transport: each send is retransmitted every
    `rto` seconds until a copy arrives AND its ACK comes back. Data and ACK are each
    lost with probability `loss`. A lost ACK causes a duplicate delivery."""
    rto = 0.2
    max_attempts = 60

    def __init__(self, my_id, net, loss=0.0):
        super().__init__(my_id, net)
        self.loss = loss
        self.sent = 0
        self.retx = 0

    def send(self, peer, msg_type, payload):
        self.sent += 1
        threading.Thread(target=self._reliable, args=(peer, msg_type, payload),
                         daemon=True).start()

    def _reliable(self, peer, msg_type, payload):
        for attempt in range(self.max_attempts):
            target = self.net.nodes.get(peer)
            if target is None or not self.alive:
                return
            if attempt:
                self.retx += 1
            if random.random() >= self.loss:                       # data arrived
                threading.Thread(target=self._arrive,
                                 args=(target, msg_type, payload), daemon=True).start()
                if random.random() >= self.loss:                   # ACK arrived too
                    return
            time.sleep(self.rto)

    def _arrive(self, target, msg_type, payload):
        if self.net.delay:
            time.sleep(self.net.delay)
        target._on_receive(self.my_id, msg_type, payload, 0)


def pid(i):
    return f"{i * 0x1111111111111111:016x}"


def make_peer(i, net, loss=0.0, on_msg=None):
    tr = ReliableLossyTransport(pid(i), net, loss)
    router = MessageRouter(tr)
    table = PeerTable(pid(i), ("127.0.0.1", 9000 + i), f"peer{i}")
    chat = Chat(pid(i), router, table, f"peer{i}", on_message=on_msg or (lambda m: None))
    mem = Membership(pid(i), router, table, f"peer{i}", get_history=chat.get_history,
                     on_history=chat.on_history, hb_interval=HB, peer_timeout=TIMEOUT)
    mem.start()
    return {"id": pid(i), "tr": tr, "table": table, "chat": chat, "mem": mem}


def wait_until(cond, limit=20.0):
    t0 = time.perf_counter()
    while time.perf_counter() - t0 < limit:
        if cond():
            return time.perf_counter() - t0
        time.sleep(0.005)
    return None


# ---------------------------------------------------------------- experiment 1 + 2
def membership_run(n):
    net = FakeNetwork(delay=0.005)
    peers = [make_peer(i, net) for i in range(1, n)]
    for p in peers[1:]:
        assert p["mem"].join(peers[0]["id"])
    wait_until(lambda: all(len(p["table"].get_peers()) == n - 1 for p in peers))

    last = make_peer(n, net)
    everyone = peers + [last]
    t0 = time.perf_counter()
    assert last["mem"].join(peers[0]["id"])
    t_join = time.perf_counter() - t0
    t_conv = wait_until(lambda: all(len(p["table"].get_peers()) == n for p in everyone))
    t_conv = (t_conv or 20.0) + t_join
    time.sleep(1.0)                                  # let heartbeats settle

    net.remove(last["id"])                           # crash
    last["mem"].stop()
    t1 = time.perf_counter()
    t_crash = wait_until(lambda: all(last["id"] not in p["table"].get_peers() for p in peers),
                         limit=15.0)
    for p in everyone:
        p["mem"].stop()
    return t_join, t_conv, (t_crash if t_crash is not None else 15.0)


def run_membership():
    sizes = [2, 4, 6, 8, 10]
    rows = []
    for n in sizes:
        for rep in range(REPS):
            tj, tc, td = membership_run(n)
            rows.append({"peers": n, "rep": rep + 1, "join_reply_s": round(tj, 4),
                         "join_converged_s": round(tc, 4), "crash_detect_s": round(td, 4)})
            print(f"  n={n:2d} rep={rep + 1}: join reply {tj * 1000:6.1f} ms, "
                  f"all tables updated {tc * 1000:6.1f} ms, crash detected {td:5.2f} s")
    with open(os.path.join(OUT, "membership_times.csv"), "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)

    def stats(col):
        m, lo, hi = [], [], []
        for n in sizes:
            v = [r[col] for r in rows if r["peers"] == n]
            m.append(statistics.mean(v))
            lo.append(statistics.mean(v) - min(v))
            hi.append(max(v) - statistics.mean(v))
        return m, [lo, hi]

    fig, ax = plt.subplots(1, 2, figsize=(11, 4))
    for col, label, color in (("join_reply_s", "new peer gets WELCOME", "tab:blue"),
                              ("join_converged_s", "all peers know the new peer", "tab:green")):
        m, err = stats(col)
        ax[0].errorbar(sizes, [x * 1000 for x in m],
                       yerr=[[x * 1000 for x in err[0]], [x * 1000 for x in err[1]]],
                       marker="o", capsize=3, label=label, color=color)
    ax[0].set_xlabel("Number of peers")
    ax[0].set_ylabel("Time (ms)")
    ax[0].set_title("Join time vs number of peers")
    ax[0].grid(True)
    ax[0].legend()
    m, err = stats("crash_detect_s")
    ax[1].errorbar(sizes, m, yerr=err, marker="s", capsize=3, color="tab:red")
    ax[1].axhline(TIMEOUT, ls="--", color="gray", label=f"timeout = {TIMEOUT} s")
    ax[1].set_xlabel("Number of peers")
    ax[1].set_ylabel("Time until all peers remove it (s)")
    ax[1].set_title(f"Crash-detection time (heartbeat {HB} s)")
    ax[1].grid(True)
    ax[1].legend()
    ax[1].set_ylim(bottom=0)
    plt.tight_layout()
    plt.savefig(os.path.join(OUT, "membership_times.png"), dpi=150)
    print("  saved membership_times.png / .csv")


# ---------------------------------------------------------------- experiment 3
def chat_run(loss, n=4, per_sender=25):
    net = FakeNetwork(delay=0.005)
    lock = threading.Lock()
    received = {i: [] for i in range(1, n + 1)}

    def cb(i):
        def f(m):
            if m["from"] != pid(i) and not m.get("private"):
                with lock:
                    received[i].append((m["from"], m["seq"]))
        return f

    peers = [make_peer(i, net, 0.0, cb(i)) for i in range(1, n + 1)]
    for p in peers[1:]:
        assert p["mem"].join(peers[0]["id"])
    wait_until(lambda: all(len(p["table"].get_peers()) == n for p in peers))
    time.sleep(0.5)
    for p in peers:
        p["tr"].sent = p["tr"].retx = 0
        p["tr"].loss = loss
        p["chat"].latencies.clear()

    def blast(p):
        for k in range(per_sender):
            p["chat"].send(f"m{k}")
            time.sleep(0.02)

    threads = [threading.Thread(target=blast, args=(p,)) for p in peers]
    t0 = time.perf_counter()
    [t.start() for t in threads]
    [t.join() for t in threads]
    done = wait_until(lambda: all(len(received[i]) >= (n - 1) * per_sender
                                  for i in received), limit=60.0)
    total_time = time.perf_counter() - t0

    ok = done is not None
    for i in received:
        for s in range(1, n + 1):
            seqs = [q for f, q in received[i] if f == pid(s)]
            if i != s and seqs != list(range(1, per_sender + 1)):
                ok = False                         # missing, duplicated or out of order

    lat = [x for p in peers for x in p["chat"].latencies]
    sent = sum(p["tr"].sent for p in peers)
    retx = sum(p["tr"].retx for p in peers)
    for p in peers:
        p["mem"].stop()
    return lat, retx / max(sent, 1), ok, total_time


def run_chat():
    losses = [0.0, 0.05, 0.10, 0.20]
    rows = []
    for loss in losses:
        lat, rx, oks, tt = [], [], [], []
        for _ in range(REPS):
            l, r, ok, t = chat_run(loss)
            lat += l
            rx.append(r)
            oks.append(ok)
            tt.append(t)
        lat.sort()
        row = {"loss_percent": int(loss * 100),
               "mean_latency_ms": round(statistics.mean(lat) * 1000, 2),
               "p95_latency_ms": round(lat[int(0.95 * (len(lat) - 1))] * 1000, 2),
               "max_latency_ms": round(lat[-1] * 1000, 2),
               "retransmissions_per_message": round(statistics.mean(rx), 3),
               "all_delivered_in_order_no_duplicates": all(oks)}
        rows.append(row)
        print(f"  loss {row['loss_percent']:2d}%: mean {row['mean_latency_ms']:7.1f} ms, "
              f"p95 {row['p95_latency_ms']:7.1f} ms, retx/msg {row['retransmissions_per_message']:.2f}, "
              f"ordered+no dups: {row['all_delivered_in_order_no_duplicates']}")
    with open(os.path.join(OUT, "chat_latency_vs_loss.csv"), "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)

    x = [r["loss_percent"] for r in rows]
    fig, ax = plt.subplots(1, 2, figsize=(11, 4))
    ax[0].plot(x, [r["mean_latency_ms"] for r in rows], "o-", label="mean")
    ax[0].plot(x, [r["p95_latency_ms"] for r in rows], "s--", label="95th percentile")
    ax[0].set_xlabel("Packet loss (%)")
    ax[0].set_ylabel("Chat delivery latency (ms)")
    ax[0].set_title("Group chat latency vs packet loss")
    ax[0].set_xticks(x)
    ax[0].grid(True)
    ax[0].legend()
    ax[1].plot(x, [r["retransmissions_per_message"] for r in rows], "o-", color="tab:red")
    ax[1].set_xlabel("Packet loss (%)")
    ax[1].set_ylabel("Retransmissions per message")
    ax[1].set_title("Retransmission cost of chat")
    ax[1].set_xticks(x)
    ax[1].grid(True)
    plt.tight_layout()
    plt.savefig(os.path.join(OUT, "chat_latency_vs_loss.png"), dpi=150)
    print("  saved chat_latency_vs_loss.png / .csv")


if __name__ == "__main__":
    print("Experiment 1+2: join time and crash-detection time vs number of peers")
    run_membership()
    print("Experiment 3: chat latency under packet loss")
    run_chat()
    print("Done. Results are in member2_membership/results/")