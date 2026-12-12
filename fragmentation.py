
import os
import math
import hashlib
import secrets
import struct

from packet import MAX_PAYLOAD_SIZE


# 16 bytes transfer ID
# 4 bytes chunk index
# 4 bytes total chunks
# 32 bytes SHA-256 hash
METADATA_FORMAT = "!16sII32s"
METADATA_SIZE = struct.calcsize(METADATA_FORMAT)

# Hex encoding doubles the size:
# (56 + 500) * 2 = 1112 bytes
# Maximum packet payload = 1160 bytes
CHUNK_DATA_SIZE = 500


def fragment_file(file_path):

    if not os.path.isfile(file_path):
        raise FileNotFoundError(file_path)

    with open(file_path, "rb") as file:
        file_data = file.read()

    if (METADATA_SIZE + CHUNK_DATA_SIZE) * 2 > MAX_PAYLOAD_SIZE:
        raise ValueError("Chunk size exceeds transport payload limit")

    transfer_id = secrets.token_bytes(16)

    file_hash = hashlib.sha256(file_data).digest()

    total_chunks = max(
        1,
        math.ceil(len(file_data) / CHUNK_DATA_SIZE)
    )

    chunks = []

    for index in range(total_chunks):

        start = index * CHUNK_DATA_SIZE
        end = start + CHUNK_DATA_SIZE

        chunk_data = file_data[start:end]

        metadata = struct.pack(
            METADATA_FORMAT,
            transfer_id,
            index,
            total_chunks,
            file_hash
        )

        chunks.append(metadata + chunk_data)

    print("\nFile fragmentation completed")
    print("File size:", len(file_data), "bytes")
    print("Chunk size:", CHUNK_DATA_SIZE, "bytes")
    print("Total chunks:", total_chunks)

    return transfer_id, chunks, file_hash


def parse_chunk(payload):

    if len(payload) < METADATA_SIZE:
        raise ValueError("Invalid chunk metadata")

    metadata = payload[:METADATA_SIZE]

    (
        transfer_id,
        index,
        total_chunks,
        file_hash
    ) = struct.unpack(METADATA_FORMAT, metadata)

    chunk_data = payload[METADATA_SIZE:]

    if total_chunks == 0 or index >= total_chunks:
        raise ValueError("Invalid chunk index")

    if len(chunk_data) > CHUNK_DATA_SIZE:
        raise ValueError("Chunk data is too large")

    if index < total_chunks - 1 and len(chunk_data) != CHUNK_DATA_SIZE:
        raise ValueError("Invalid non-final chunk size")

    return {
        "transfer_id": transfer_id,
        "index": index,
        "total_chunks": total_chunks,
        "file_hash": file_hash,
        "data": chunk_data
    }
