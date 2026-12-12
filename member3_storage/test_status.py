# test_status.py
import shutil
from fake_transport import FakeNetwork, FakeTransport
from storage_service import StorageService
from chunker import make_manifest
from ids import make_peer_id

shutil.rmtree("storage", ignore_errors=True)

net = FakeNetwork()
ids = [make_peer_id(n) for n in ["p1", "p2", "p3", "p4"]]
svc = {i: StorageService(i, FakeTransport(i, net)) for i in ids}

m = make_manifest("samples/peer3_a.bin", "peer3_a.bin")
for s in svc.values():
    s.peers = list(ids)
    s.sm.manifests[m["file_id"]] = m

svc[ids[0]].sm.seed_file("samples/peer3_a.bin", "peer3_a.bin", ids)

for i in ids:
    st = svc[i].status()
    print(i[:6], "chunks:", st["total_chunks"], "KB:", st["kb_used"])

# p2 crashes, async update
net.remove(ids[1])
alive = [i for i in ids if i != ids[1]]
threads = [svc[i].update_peers_async(alive) for i in alive]
for t in threads:
    t.join()                      # the test waits; the real system does not

print("\nafter crash:")
total = 0
for i in alive:
    st = svc[i].status()
    total += st["total_chunks"]
    print(i[:6], "chunks:", st["total_chunks"])

print("total copies:", total, "(expected", 2 * m["num_chunks"], ")")
print("PASS" if total == 2 * m["num_chunks"] else "FAIL")