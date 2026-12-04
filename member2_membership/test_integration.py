import hashlib
import shutil
import threading
import time

from node import Node, ensure_samples
from ids import make_peer_id
from fake_net import FakeNetwork, FakeTransport

# chunks left over from earlier runs would make the results meaningless
shutil.rmtree("storage", ignore_errors=True)
shutil.rmtree("downloads", ignore_errors=True)

net = FakeNetwork(delay=0.01)
nodes = {}
for i in range(1, 5):
    name = f"peer{i}"
    pid = make_peer_id(name)
    nodes[i] = Node(name, FakeTransport(pid, net), pid, ("127.0.0.1", 9000 + i),
                    files=ensure_samples(name), on_chat=lambda m: None,
                    hb_interval=0.3, peer_timeout=2.0)
    nodes[i].start()
    if i > 1:
        assert nodes[i].join(nodes[1].id)
manifests = nodes[1].storage.sm.manifests


def copies(fid, idx, alive):
    return sum(1 for n in alive if n.storage.sm.store.has(fid, idx))


def all_replicated(alive, need=2):
    return all(copies(fid, i, alive) >= need
               for fid, m in manifests.items() for i in range(m["num_chunks"]))


def wait(cond, limit):
    t0 = time.time()
    while time.time() - t0 < limit:
        if cond():
            return time.time() - t0
        time.sleep(0.3)
    return None


assert wait(lambda: len(manifests) == 8, 10) is not None, "manifests did not spread"
assert wait(lambda: all(n.seed_done.is_set() for n in nodes.values()), 180) is not None, \
    "seeding did not finish"
t = wait(lambda: all_replicated(list(nodes.values())), 30)
assert t is not None, "files were not fully replicated"
print("1. 8 files spread, every chunk on 2 peers  OK")

for fid, m in manifests.items():
    for n in nodes.values():
        assert not all(n.storage.sm.store.has(fid, i) for i in range(m["num_chunks"])), \
            f"{n.name} holds a complete file"
print("2. no peer holds a complete file  OK")

killed = threading.Event()
calls = [0]


def crash():
    killed.set()
    net.remove(nodes[3].id)
    nodes[3].kill()
    print("   >>> peer3 killed during the download")


def on_progress(done, total):
    calls[0] += 1
    if calls[0] == 4 and not killed.is_set():
        crash()


rep = nodes[1].download.download("peer2_b.bin", on_progress=on_progress)
assert killed.is_set(), "the download finished before the kill"
original = open("samples/peer2_b.bin", "rb").read()
assert hashlib.sha256(open(rep.path, "rb").read()).digest() == hashlib.sha256(original).digest()
print(f"3. download finished after the kill, file identical  OK "
      f"(failovers={rep.stats.failovers}, timeouts={rep.stats.timeouts}, "
      f"sources={len(rep.stats.bytes_by_peer)})")

alive = [nodes[i] for i in (1, 2, 4)]
t = wait(lambda: all(nodes[i].table.get_peers() == sorted(n.id for n in alive) for i in (1, 2, 4)), 15)
assert t is not None
print("4. crash noticed by all peers  OK")
t = wait(lambda: all_replicated(alive), 90)
assert t is not None, "chunks were not re-replicated"
print(f"5. lost chunks re-replicated, every chunk on 2 live peers  OK ({t:.1f} s)")
print("INTEGRATION TEST PASSED")