import os, random, sys

peer = sys.argv[1] if len(sys.argv) > 1 else "peer3"
os.makedirs("samples", exist_ok=True)

def make(name, size_mb, seed):
    rng = random.Random(seed)
    with open(os.path.join("samples", name), "wb") as f:
        f.write(rng.randbytes(int(size_mb * 1024 * 1024)))

n = int(peer[-1]) if peer[-1].isdigit() else 0
make(f"{peer}_a.bin", 2.5, seed=n * 10 + 1)
make(f"{peer}_b.bin", 3.0, seed=n * 10 + 2)
print("Created files for", peer)