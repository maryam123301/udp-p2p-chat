"""All four parts together over REAL UDP sockets (127.0.0.1), 4 peers in one process.

    python integration_test_real_udp.py [--loss 0.05]

Checks: peers find each other, files are spread (every chunk on 2 peers, nobody holds a
whole file), a download works while a source peer is killed, the file is identical,
the others notice the crash, and the lost chunks are re-replicated.
Runs in a temporary folder, so it never touches your own storage/ or downloads/ folders.
"""
import argparse
import hashlib
import os
import sys
import tempfile
import threading
import time

ROOT = os.path.dirname(os.path.abspath(__file__))
for p in (ROOT, os.path.join(ROOT, "member3_storage"), os.path.join(ROOT, "member2_membership")):
    if p not in sys.path:
        sys.path.insert(0, p)

ap = argparse.ArgumentParser()
ap.add_argument("--loss", type=float, default=0.0)
args = ap.parse_args()

os.chdir(tempfile.mkdtemp(prefix="p2p_test_"))

from node import Node, ensure_samples
from ids import make_peer_id
from udp_transport import UdpTransport

nodes, transports = {}, {}
for i in range(1, 5):
    name = f"peer{i}"
    pid = make_peer_id(name)
    tr = UdpTransport(pid, "127.0.0.1", 0, loss=args.loss)
    n = Node(name, tr, pid, ("127.0.0.1", tr.port), files=ensure_samples(name),
             on_chat=lambda m: None, hb_interval=0.3, peer_timeout=2.5)
    tr.addr_lookup = n.table.get_addr
    tr.start()
    n.start()
    nodes[i], transports[i] = n, tr
    if i > 1:
        tr.add_peer(nodes[1].id, ("127.0.0.1", transports[1].port))
        assert any(n.join(nodes[1].id) for _ in range(3)), f"{name} could not join"
print(f"0. 4 peers joined over UDP (simulated loss {args.loss:.0%})  OK")

manifests = nodes[1].storage.sm.manifests


def wait(cond, limit):
    t0 = time.time()
    while time.time() - t0 < limit:
        if cond():
            return time.time() - t0
        time.sleep(0.3)
    return None


def copies(fid, idx, alive):
    return sum(1 for n in alive if n.storage.sm.store.has(fid, idx))


def all_replicated(alive):
    return all(copies(fid, i, alive) >= 2 for fid, m in manifests.items() for i in range(m["num_chunks"]))


assert wait(lambda: len(manifests) == 8, 20) is not None, "manifests did not spread"
assert wait(lambda: all(n.seed_done.is_set() for n in nodes.values()), 240) is not None, "seeding did not finish"
assert wait(lambda: all_replicated(list(nodes.values())), 60) is not None, "files were not fully replicated"
print("1. 8 files spread, every chunk on 2 peers  OK")
for fid, m in manifests.items():
    for n in nodes.values():
        assert not all(n.storage.sm.store.has(fid, i) for i in range(m["num_chunks"])), f"{n.name} holds a whole file"
print("2. no peer holds a complete file  OK")

killed = threading.Event()
calls = [0]


def crash():
    killed.set()
    transports[3].close()          # silent death: no LEAVE message
    nodes[3].kill()
    print("   >>> peer3 killed during the download")


def on_progress(done, total):
    calls[0] += 1
    if calls[0] == 6 and not killed.is_set():
        crash()


t0 = time.time()
rep = nodes[1].download.download("peer2_b.bin", on_progress=on_progress)
dt = time.time() - t0
assert killed.is_set(), "download finished before the kill"
original = open(os.path.join("samples", "peer2_b.bin"), "rb").read()
assert hashlib.sha256(open(rep.path, "rb").read()).digest() == hashlib.sha256(original).digest()
print(f"3. download finished after the kill, file identical  OK  "
      f"({dt:.1f} s, failovers={rep.stats.failovers}, timeouts={rep.stats.timeouts}, "
      f"sources={len(rep.stats.bytes_by_peer)})")

alive = [nodes[i] for i in (1, 2, 4)]
want = sorted(n.id for n in alive)
assert wait(lambda: all(nodes[i].table.get_peers() == want for i in (1, 2, 4)), 20) is not None
print("4. crash noticed by all remaining peers  OK")
t = wait(lambda: all_replicated(alive), 120)
assert t is not None, "chunks were not re-replicated"
print(f"5. lost chunks re-replicated, every chunk on 2 live peers  OK ({t:.1f} s)")

out = nodes[1].download.handle_command("/download peer4_a.bin")
assert out.startswith("Saved"), out
print("6. second download with 3 peers left  OK")
for tr in transports.values():
    tr.close()
print("REAL-UDP INTEGRATION TEST PASSED")
