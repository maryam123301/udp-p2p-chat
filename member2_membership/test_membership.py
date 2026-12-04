import time
from fake_net import FakeNetwork, FakeTransport
from router import MessageRouter
from peer_table import PeerTable
from membership import Membership

net = FakeNetwork()
ids = {i: f"{i * 0x1111111111111111:016x}" for i in range(1, 5)}
nodes, events = {}, {}


def make(i):
    t = FakeTransport(ids[i], net)
    r = MessageRouter(t)
    tb = PeerTable(ids[i], ("127.0.0.1", 9000 + i), f"peer{i}")
    m = Membership(ids[i], r, tb, f"peer{i}", hb_interval=0.2, peer_timeout=0.8)
    events[i] = []
    tb.on_peer_joined(lambda peers, i=i: events[i].append(("joined", peers)))
    tb.on_peer_left(lambda peers, i=i: events[i].append(("left", peers)))
    m.start()
    nodes[i] = (t, tb, m)


def wait_until(cond, limit=5.0):
    t0 = time.monotonic()
    while time.monotonic() - t0 < limit:
        if cond():
            return time.monotonic() - t0
        time.sleep(0.02)
    return None


for i in range(1, 5):
    make(i)

# peer2 and peer3 join through peer1, peer4 joins through peer3 (not peer1)
assert nodes[2][2].join(ids[1])
assert nodes[3][2].join(ids[1])
assert nodes[4][2].join(ids[3])
time.sleep(0.5)

everyone = sorted(ids.values())
for i in range(1, 5):
    assert nodes[i][1].get_peers() == everyone, f"peer{i} sees {nodes[i][1].get_peers()}"
print("1. all 4 peers have the same peer table  OK")
assert events[1][-1] == ("joined", everyone)
print("2. callbacks received the FULL peer list  OK")

# ---- crash peer3 ----
net.remove(ids[3])
nodes[3][2].stop()
dt = wait_until(lambda: all(ids[3] not in nodes[i][1].get_peers() for i in (1, 2, 4)))
assert dt is not None, "crash not detected"
print(f"3. crash of peer3 detected by all in {dt:.2f} s  OK")

# ---- peer4 leaves gracefully ----
nodes[4][2].leave()
dt = wait_until(lambda: all(ids[4] not in nodes[i][1].get_peers() for i in (1, 2)))
assert dt is not None
print(f"4. graceful LEAVE of peer4 seen in {dt:.2f} s  OK")
assert nodes[1][1].get_peers() == sorted([ids[1], ids[2]])
print("MEMBERSHIP TESTS PASSED")