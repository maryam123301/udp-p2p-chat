import hashlib
from config import REPLICAS

def _score(peer_id: str, file_id: str, idx: int) -> int:
    text = f"{peer_id}|{file_id}|{idx}".encode()
    return int(hashlib.sha256(text).hexdigest(), 16)

def owners(file_id, idx, peers, replicas=REPLICAS):
    """Return the `replicas` peers with the highest score for this chunk."""
    ranked = sorted(peers, key=lambda p: _score(p, file_id, idx), reverse=True)
    return ranked[:replicas]

def chunk_map(manifest, peers, replicas=REPLICAS):
    """{chunk_index: [peer, peer]}, this is what WELCOME sends to a new peer."""
    return {i: owners(manifest["file_id"], i, peers, replicas)
            for i in range(manifest["num_chunks"])}

def no_single_peer_has_all(manifest, peers, replicas=REPLICAS):
    """Requirement check: nobody holds a complete file."""
    cmap = chunk_map(manifest, peers, replicas)
    for p in peers:
        if all(p in holders for holders in cmap.values()):
            return False
    return True

def full_chunk_map(manifests, peers, replicas=REPLICAS):
    """
    Contract format: {file_id: {chunk_id: [peer_ids]}}
    manifests = {file_id: manifest}  (StorageManager.manifests)
    Ye WELCOME mein jata hai aur downloader (Member 4) isse use karta hai.
    """
    return {
        fid: {i: owners(fid, i, peers, replicas)
              for i in range(m["num_chunks"])}
        for fid, m in manifests.items()
    }