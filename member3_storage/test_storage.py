# test_storage.py
# Tests the whole storage logic without a network:
#   1) seeding         -> no single peer should hold a full file
#   2) peer crash (B)  -> re-replication, every chunk back on 2 live peers
#   3) peer join (E)   -> the new peer takes its share
#   4) download test   -> join the chunks back together and compare with the original

import os
import shutil

from chunker import make_manifest, sha256_hex
from placement import no_single_peer_has_all
from storage_manager import StorageManager
from config import REPLICAS

FILES = [
    ("samples/peer3_a.bin", "peer3_a.bin"),
    ("samples/peer3_b.bin", "peer3_b.bin"),
]

# ---------- Cleanup: delete old storage (stale chunks can give wrong results) ----------
shutil.rmtree("storage", ignore_errors=True)

for path, _ in FILES:
    if not os.path.exists(path):
        raise SystemExit(f"{path} not found. Run 'python make_samples.py peer3' first.")

# ---------- Fake network ----------
managers = {}          # peer_id -> StorageManager


def fake_send(peer, fid, idx, data):
    """Stands in for CHUNK_STORE + ACK: call that peer's handler directly."""
    if peer not in managers:        # peer has crashed
        return False
    return managers[peer].handle_chunk_store(fid, idx, data)


def make_request(me):
    """Stands in for CHUNK_REQUEST + CHUNK_DATA."""
    def req(peer, fid, idx):
        if peer not in managers:    # peer is not alive
            return None
        kind, data = managers[peer].handle_chunk_request(fid, idx)
        return data                 # None on CHUNK_NOT_FOUND
    return req


def add_peer(pid):
    managers[pid] = StorageManager(pid, fake_send, make_request(pid))


def check_replication(manifests, alive, title):
    """Every chunk must be on at least REPLICAS live peers."""
    bad = 0
    total = 0
    for m in manifests:
        for idx in range(m["num_chunks"]):
            total += 1
            holders = [p for p in alive if managers[p].store.has(m["file_id"], idx)]
            if len(holders) < REPLICAS:
                bad += 1
                print(f"   Chunk {m['name']}#{idx} is only on {holders}!")
    print(f"[{title}] chunks checked: {total}, under-replicated: {bad}")
    return bad == 0


def download_and_verify(m, path, alive):
    """Act as a downloader: rebuild the file and check every chunk's hash."""
    rebuilt = bytearray()
    for idx in range(m["num_chunks"]):
        got = None
        for p in alive:                      # try replicas until one works
            _, data = managers[p].handle_chunk_request(m["file_id"], idx)
            if data is not None and sha256_hex(data) == m["hashes"][idx]:
                got = data
                break
        if got is None:
            return False
        rebuilt += got
    with open(path, "rb") as f:
        original = f.read()
    return bytes(rebuilt) == original


# =====================================================================
# TEST 1: Seeding
# =====================================================================
print("=== TEST 1: Seeding ===")
peers = ["A", "B", "C", "D"]
for p in peers:
    add_peer(p)

# Everyone already has the manifests (in the real system WELCOME does this)
manifests = []
for path, name in FILES:
    m = make_manifest(path, name)
    manifests.append(m)
    for mg in managers.values():
        mg.manifests[m["file_id"]] = m
    print(f"{name}: {m['size']} bytes, {m['num_chunks']} chunks")

# A seeds the first file, C seeds the second
managers["A"].seed_file(FILES[0][0], FILES[0][1], peers)
managers["C"].seed_file(FILES[1][0], FILES[1][1], peers)

for m in manifests:
    ok = no_single_peer_has_all(m, peers)
    print(f"No peer has full file ({m['name']}):", ok)
check_replication(manifests, peers, "after seeding")

# How much does each peer store?
for p in peers:
    kb = managers[p].store.bytes_used() / 1024
    print(f"   Peer {p} storage: {kb:.0f} KB")

# =====================================================================
# TEST 2: B crashes -> re-replication
# =====================================================================
print("\n=== TEST 2: Peer B crash ===")
del managers["B"]
alive = ["A", "C", "D"]

for p in alive:
    done, failed = managers[p].on_peer_left(peers, alive)
    print(f"{p}: fetched={done}, failed={failed}")

ok2 = check_replication(manifests, alive, "after B crash")

# =====================================================================
# TEST 3: New peer E joins
# =====================================================================
print("\n=== TEST 3: Peer E joins ===")
add_peer("E")
for m in manifests:                       # WELCOME provides the manifests
    managers["E"].manifests[m["file_id"]] = m

new_alive = ["A", "C", "D", "E"]
done, failed = managers["E"].on_peer_joined(alive, new_alive)
print(f"E: fetched={done}, failed={failed}")
print(f"   Peer E storage: {managers['E'].store.bytes_used() / 1024:.0f} KB")

ok3 = check_replication(manifests, new_alive, "after E join")

# =====================================================================
# TEST 4: Download + integrity (file is complete even after a crash)
# =====================================================================
print("\n=== TEST 4: Download and hash verification ===")
ok4 = True
for m, (path, name) in zip(manifests, FILES):
    good = download_and_verify(m, path, new_alive)
    print(f"{name}: file rebuilt and matches the original: {good}")
    ok4 = ok4 and good

# =====================================================================
# Final result
# =====================================================================
print("\n=== RESULT ===")
print("PASS" if (ok2 and ok3 and ok4) else "FAIL")