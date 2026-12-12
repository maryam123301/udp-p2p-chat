# local_demo.py (Member 2) - 4 peers in one process on the fake network
# Run from the repo root:  python member2_membership/local_demo.py
import argparse
import shutil
import time

from node import Node, ensure_samples       # must be imported first (sets up paths)
from ids import make_peer_id
from fake_net import FakeNetwork, FakeTransport
from cli import run_cli

ap = argparse.ArgumentParser()
ap.add_argument("--peers", type=int, default=4)
ap.add_argument("--delay", type=float, default=0.02, help="network delay per message (s)")
args = ap.parse_args()

shutil.rmtree("storage", ignore_errors=True)      # start from a clean state every time
shutil.rmtree("downloads", ignore_errors=True)

net = FakeNetwork(delay=args.delay)
nodes = {}
for i in range(1, args.peers + 1):
    name = f"peer{i}"
    pid = make_peer_id(name)
    nodes[i] = Node(name, FakeTransport(pid, net), pid, ("127.0.0.1", 9000 + i),
                    files=ensure_samples(name),
                    on_chat=None if i == 1 else (lambda m: None))
    nodes[i].start()
    if i > 1:
        assert nodes[i].join(nodes[1].id), "join failed"

print("Peers joined. Spreading file chunks (a few seconds)...")
t0 = time.time()
while time.time() - t0 < 120 and not all(n.seed_done.is_set() for n in nodes.values()):
    time.sleep(0.5)
print(f"Ready. {len(nodes[1].storage.sm.manifests)} files shared, every chunk on 2 peers.")


def kill(arg):
    n = nodes.get(int(arg)) if arg.strip().isdigit() else None
    if n is None or n.id not in net.nodes:
        print("Usage: /kill <peer number> (a peer that is still alive)")
        return
    net.remove(n.id)
    n.kill()
    print(f"{n.name} killed (simulated crash).")


print("You are peer1. Try:  /files   then   /download peer3_a.bin   then   /kill 3")
run_cli(nodes[1], extra={"/kill": kill})