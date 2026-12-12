# test_edge.py
# Bad input must be handled safely: no crash, wrong data rejected.

import shutil
from chunker import make_manifest, read_chunks
from storage_manager import StorageManager

shutil.rmtree("storage", ignore_errors=True)

sm = StorageManager("t1")
m = make_manifest("samples/peer3_a.bin", "peer3_a.bin")
fid = m["file_id"]
sm.manifests[fid] = m

_, data = next(read_chunks("samples/peer3_a.bin"))   # real data of chunk 0

# 1. A correct chunk must be stored
assert sm.handle_chunk_store(fid, 0, data) is True
print("1 OK: correct chunk stored")

# 2. Chunk 0's data sent as chunk 1: hash does not match, rejected
assert sm.handle_chunk_store(fid, 1, data) is False
print("2 OK: chunk in the wrong position rejected")

# 3. Corrupted data is rejected
assert sm.handle_chunk_store(fid, 0, b"x" + data[1:]) is False
print("3 OK: corrupted chunk rejected")

# 4. Invalid chunk number: no crash, returns False
assert sm.handle_chunk_store(fid, 999, data) is False
assert sm.handle_chunk_store(fid, -1, data) is False
print("4 OK: invalid chunk number rejected")

# 5. Unknown file ID is rejected
assert sm.handle_chunk_store("0000000000000000", 0, data) is False
print("5 OK: unknown file rejected")

# 6. A chunk I do not have returns CHUNK_NOT_FOUND
assert sm.handle_chunk_request(fid, 5)[0] == "CHUNK_NOT_FOUND"
print("6 OK: missing chunk returns NOT_FOUND")

# 7. A chunk I do have must come back unchanged
kind, got = sm.handle_chunk_request(fid, 0)
assert kind == "CHUNK_DATA" and got == data
print("7 OK: stored chunk returned correctly")

print("\nEDGE TESTS OK")