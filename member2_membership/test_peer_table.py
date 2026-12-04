import time
from peer_table import PeerTable

t = PeerTable("aaaa000000000001", ("127.0.0.1", 9001))
events = []
t.on_peer_joined(lambda peers: events.append(("joined", peers)))
t.on_peer_left(lambda peers: events.append(("left", peers)))

assert t.add_peer("bbbb000000000002", ("127.0.0.1", 9002)) is True
assert t.add_peer("bbbb000000000002", ("127.0.0.1", 9002)) is False  # duplicate
assert t.add_peer("cccc000000000003", ("127.0.0.1", 9003)) is True
assert t.remove_peer("bbbb000000000002") is True
assert t.remove_peer("aaaa000000000001") is False                      # never remove me
time.sleep(0.2)

print(events)
assert [e[0] for e in events] == ["joined", "joined", "left"]
assert t.get_peers() == ["aaaa000000000001", "cccc000000000003"]
assert t.expired(0.0) == ["cccc000000000003"]
print("PEER TABLE OK")