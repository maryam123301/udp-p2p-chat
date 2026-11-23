import hashlib
from config import CHUNK_SIZE

def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()

def read_chunks(path, chunk_size=CHUNK_SIZE):
    """Yield (index, bytes) for every chunk of the file."""
    with open(path, "rb") as f:
        idx = 0
        while True:
            block = f.read(chunk_size)
            if not block:
                break
            yield idx, block
            idx += 1

def make_manifest(path, name, chunk_size=CHUNK_SIZE):
    """
    The manifest describes a file WITHOUT containing its data.
    Every peer keeps the manifest of every shared file.
    """
    hashes, total = [], 0
    for _, block in read_chunks(path, chunk_size):
        hashes.append(sha256_hex(block))
        total += len(block)

    # file_id = first 16 hex chars (8 bytes) of the hash of all chunk hashes
    file_id = sha256_hex("".join(hashes).encode())[:16]
    return {
        "file_id": file_id,
        "name": name,
        "size": total,
        "chunk_size": chunk_size,
        "num_chunks": len(hashes),
        "hashes": hashes,        # per-chunk integrity check
    }