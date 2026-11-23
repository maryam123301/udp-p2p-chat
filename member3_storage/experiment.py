# experiment.py
# Graph: storage per peer and replication overhead vs chunk size

import os
import matplotlib
matplotlib.use("Agg")          # no window needed, save the PNG directly
import matplotlib.pyplot as plt

from chunker import read_chunks, sha256_hex
from placement import owners
from config import REPLICAS

# ---------- Settings ----------
peers = ["A", "B", "C", "D"]
files = ["samples/peer3_a.bin", "samples/peer3_b.bin"]
chunk_sizes_kb = [8, 16, 32, 64, 128, 256, 512]
HASH_BYTES = 32     # SHA-256 per chunk = 32 bytes (kept by every peer in the manifest)

# ---------- Check files ----------
for f in files:
    if not os.path.exists(f):
        raise SystemExit(f"{f} not found. Run 'python make_samples.py peer3' first.")

original = sum(os.path.getsize(f) for f in files)   # total size of both files

avg_storage = []   # average storage per peer (KB)
max_storage = []   # most loaded peer (KB)
overhead = []      # (total stored) / (original size)

print(f"{'Chunk KB':>9} {'Chunks':>7} {'Avg KB':>9} {'Max KB':>9} {'Overhead':>9}")

for kb in chunk_sizes_kb:
    cs = kb * 1024
    per_peer = {p: 0 for p in peers}
    total_chunks = 0

    for path in files:
        fid = sha256_hex(path.encode())[:16]        # good enough for a simulation
        for idx, block in read_chunks(path, cs):
            total_chunks += 1
            for p in owners(fid, idx, peers):
                per_peer[p] += len(block)

    metadata = total_chunks * HASH_BYTES            # manifest cost (on every peer)
    stored = [v + metadata for v in per_peer.values()]

    avg = sum(stored) / len(peers) / 1024
    mx = max(stored) / 1024
    ovh = (sum(per_peer.values()) + metadata * len(peers)) / original

    avg_storage.append(avg)
    max_storage.append(mx)
    overhead.append(ovh)
    print(f"{kb:>9} {total_chunks:>7} {avg:>9.0f} {mx:>9.0f} {ovh:>9.4f}")

# ---------- Graph ----------
fig, ax = plt.subplots(1, 2, figsize=(11, 4))

ax[0].plot(chunk_sizes_kb, avg_storage, "o-", label="average per peer")
ax[0].plot(chunk_sizes_kb, max_storage, "s--", label="max (most loaded) peer")
ax[0].set_xscale("log", base=2)
ax[0].set_xlabel("Chunk size (KB)")
ax[0].set_ylabel("Storage per peer (KB)")
ax[0].set_title("Storage per peer vs chunk size")
ax[0].legend()
ax[0].grid(True)

ax[1].plot(chunk_sizes_kb, overhead, "o-", color="tab:red")
ax[1].set_xscale("log", base=2)
ax[1].set_xlabel("Chunk size (KB)")
ax[1].set_ylabel("Replication overhead (stored / original)")
ax[1].set_title(f"Replication overhead (ideal = {REPLICAS}.0x)")
ax[1].grid(True)

plt.tight_layout()
plt.savefig("storage_vs_chunk_size.png", dpi=150)
print("Saved storage_vs_chunk_size.png")