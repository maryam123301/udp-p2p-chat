# test_service.py
import shutil
from fake_transport import FakeNetwork, FakeTransport
from storage_service import StorageService
from chunker import make_manifest
from ids import make_peer_id
from placement import no_single_peer_has_all

shutil.rmtree("storage", ignore_errors=True)

net = FakeNetwork()
ids = [make_peer_id(n) for n in ["p1", "p2", "p3", "p4"]]
svc = {i: StorageService(i, FakeTransport(i, net)) for i in ids}

FILES = [("samples/peer3_a.bin", "peer3_a.bin"),
         ("samples/peer3_b.bin", "peer3_b.bin")]
manifests = [make_manifest(p, n) for p, n in FILES]
for s in svc.values():
    s.peers = list(ids)
    for m in manifests:
        s.sm.manifests[m["file_id"]] = m


def count_bad(peer_list):
    bad = 0
    for m in manifests:
        for idx in range(m["num_chunks"]):
            holders = [i for i in peer_list
                       if svc[i].sm.store.has(m["file_id"], idx)]
            if len(holders) < 2:
                bad += 1
    return bad


# ---------- p1 seeds ----------
print("-- seeding --")
for (path, name) in FILES:
    svc[ids[0]].sm.seed_file(path, name, ids)
for m in manifests:
    print(m["name"], "no peer has full:", no_single_peer_has_all(m, ids))
bad1 = count_bad(ids)
print("under-replicated after seeding:", bad1)

# ---------- p2 crashes ----------
print("\n-- p2 crash --")
net.remove(ids[1])
alive = [i for i in ids if i != ids[1]]
for i in alive:
    print(i[:6], svc[i].update_peers(alive))
bad2 = count_bad(alive)
print("under-replicated after crash:", bad2)

# ---------- p5 joins ----------
print("\n-- p5 joins --")
new_id = make_peer_id("p5")
svc[new_id] = StorageService(new_id, FakeTransport(new_id, net))
for m in manifests:                      # WELCOME provides the manifests
    svc[new_id].sm.manifests[m["file_id"]] = m

new_alive = alive + [new_id]
svc[new_id].peers = list(alive)          # peer list from before the join
print("p5 fetched:", svc[new_id].update_peers(new_alive))
bad3 = count_bad(new_alive)
print("under-replicated after join:", bad3)

# ---------- Result ----------
print("\n=== RESULT ===")
print("PASS" if (bad1 == 0 and bad2 == 0 and bad3 == 0) else "FAIL")