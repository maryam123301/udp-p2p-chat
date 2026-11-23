# test_messages.py
from messages import *
from chunker import make_manifest
from placement import full_chunk_map
from ids import make_peer_id, id_to_int, int_to_id

# pack -> unpack must give back the same values
fid = "a3f91c0d22b8e714"
assert unpack_chunk_request(pack_chunk_request(fid, 7)) == (fid, 7)
assert unpack_chunk_data(pack_chunk_data(fid, 7, b"hello")) == (fid, 7, b"hello")
assert unpack_chunk_store(pack_chunk_store(fid, 9, b"x" * 65536))[2] == b"x" * 65536

# manifest
m = make_manifest("samples/peer3_a.bin", "peer3_a.bin")
assert unpack_manifest(pack_manifest(m)) == m
print("Manifest JSON size:", len(pack_manifest(m)), "bytes")

# peer ID round trip
pid = make_peer_id("peer1")
assert int_to_id(id_to_int(pid)) == pid

# chunk map in the team contract format
peers = [make_peer_id(n) for n in ["p1", "p2", "p3", "p4"]]
cm = full_chunk_map({m["file_id"]: m}, peers)
first = cm[m["file_id"]][0]
print("Chunk 0 owners:", first)
assert len(first) == 2

print("ALL OK")