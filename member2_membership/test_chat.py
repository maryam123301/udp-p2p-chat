import json
import threading
import time
from fake_net import FakeNetwork, FakeTransport
from router import MessageRouter
from peer_table import PeerTable
from membership import Membership
from chat import Chat, CHAT

net = FakeNetwork()
ids = {i: f"{i * 0x1111111111111111:016x}" for i in range(1, 6)}
got, nodes = {}, {}


def make(i):
    t = FakeTransport(ids[i], net)
    r = MessageRouter(t)
    tb = PeerTable(ids[i], ("127.0.0.1", 9000 + i), f"peer{i}")
    got[i] = []
    c = Chat(ids[i], r, tb, f"peer{i}",
             on_message=lambda m, i=i: got[i].append(m), gap_timeout=2.0)
    m = Membership(ids[i], r, tb, f"peer{i}", get_history=c.get_history,
                   on_history=c.on_history, hb_interval=0.2, peer_timeout=2.0)
    m.start()
    nodes[i] = (t, tb, m, c)


def wait_until(cond, limit=6.0):
    t0 = time.monotonic()
    while time.monotonic() - t0 < limit:
        if cond():
            return True
        time.sleep(0.02)
    return False


def group_from(i, s):
    return [m["text"] for m in got[i] if m["from"] == ids[s] and not m.get("private")]


for i in range(1, 5):
    make(i)
for i in (2, 3, 4):
    assert nodes[i][2].join(ids[1])
time.sleep(0.5)

# ---- 1. everybody sends 20 messages at the same time ----
def blast(s):
    for k in range(1, 21):
        nodes[s][3].send(f"{s}-{k}")


threads = [threading.Thread(target=blast, args=(s,)) for s in range(1, 5)]
[t.start() for t in threads]
[t.join() for t in threads]
assert wait_until(lambda: all(len(group_from(i, s)) == 20
                              for i in range(1, 5) for s in range(1, 5)))
for i in range(1, 5):
    for s in range(1, 5):
        assert group_from(i, s) == [f"{s}-{k}" for k in range(1, 21)], (i, s)
print("1. 4 peers x 20 messages: every peer got all of them, in order, no duplicates  OK")

# ---- 2. duplicate injection ----
before = len(got[2])
dup = json.dumps(next(m for m in got[2] if m["from"] == ids[1])).encode()
nodes[2][3]._handle(ids[1], CHAT, dup, 0)
nodes[2][3]._handle(ids[1], CHAT, dup, 0)
assert len(got[2]) == before
print("2. duplicate packets ignored  OK")

# ---- 3. late joiner gets history, then live messages in order ----
make(5)
assert nodes[5][2].join(ids[1])
time.sleep(0.6)
hist = [m for m in got[5] if m.get("history")]
assert len(hist) == 50, len(hist)
for k in range(21, 24):
    nodes[1][3].send(f"1-{k}")
assert wait_until(lambda: len(group_from(5, 1)) >= 3 and
                  all(len(group_from(i, 1)) == 23 for i in (2, 3, 4)))
live = [m["text"] for m in got[5] if m["from"] == ids[1] and not m.get("history")]
assert live == ["1-21", "1-22", "1-23"], live
print("3. peer5 joined late: got 50 history messages, then live ones in order  OK")

# ---- 4. private message ----
nodes[2][3].send_private("peer3", "secret")
assert wait_until(lambda: any(m.get("private") for m in got[3]))
time.sleep(0.3)
assert not any(m.get("private") for m in got[4])
print("4. private message reached only peer3  OK")

lat = [x for i in nodes for x in nodes[i][3].latencies]
print(f"average delivery latency on the fake network: {sum(lat) / len(lat) * 1000:.1f} ms")
print("CHAT TESTS PASSED")